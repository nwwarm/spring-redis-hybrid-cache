package io.github.nwwarm.hybridcache.core;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.nwwarm.hybridcache.config.CacheProperties;
import io.github.nwwarm.hybridcache.invalidation.InvalidationDispatcher;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Answers;
import org.redisson.RedissonLock;
import org.redisson.api.RAtomicLong;
import org.redisson.api.RBucket;
import org.redisson.api.RFuture;
import org.redisson.api.RedissonClient;
import org.redisson.misc.CompletableFutureWrapper;
import org.springframework.cache.caffeine.CaffeineCache;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The async {@code retrieve(key, loader)} path must release the cross-node
 * lock it acquired. Redisson identifies the lock owner by thread id, and the
 * release runs in a future callback on a different thread than the acquire.
 *
 * <p>The lock is a partial mock of {@link RedissonLock}: the overloads without
 * a thread id run Redisson's real code (which reads the calling thread's id);
 * only the overloads that would talk to Redis are replaced.
 */
class AsyncLockReleaseTest {

    private static final String CACHE_NAME = "async-lock";
    private static final long NOT_HELD = -1L;

    enum Tier { NEAR_CACHE, DISTRIBUTED_ONLY }

    private final AtomicLong lockOwner = new AtomicLong(NOT_HELD);
    private final AtomicInteger acquisitions = new AtomicInteger();
    private final AtomicInteger reads = new AtomicInteger();
    private volatile Object valueOnRecheck;

    private ExecutorService readThread;
    private ExecutorService writeThread;

    @BeforeEach
    void startThreads() {
        readThread = Executors.newSingleThreadExecutor();
        writeThread = Executors.newSingleThreadExecutor();
    }

    @AfterEach
    void stopThreads() {
        readThread.shutdownNow();
        writeThread.shutdownNow();
    }

    @ParameterizedTest
    @EnumSource(Tier.class)
    void lockIsReleased_afterLoaderSucceeds(Tier tier) throws Exception {
        Object value = cache(tier)
                .retrieve("k", () -> CompletableFuture.completedFuture("loaded"))
                .get(10, TimeUnit.SECONDS);

        assertThat(value).isEqualTo("loaded");
        assertLockWasTakenAndReleased();
    }

    @ParameterizedTest
    @EnumSource(Tier.class)
    void lockIsReleased_afterLoaderFails(Tier tier) {
        CompletableFuture<Object> result = cache(tier).retrieve("k",
                () -> CompletableFuture.failedFuture(new IllegalStateException("loader failed")));

        assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS)).hasRootCauseMessage("loader failed");
        assertLockWasTakenAndReleased();
    }

    @ParameterizedTest
    @EnumSource(Tier.class)
    void lockIsReleased_whenRecheckFindsValue(Tier tier) throws Exception {
        valueOnRecheck = "from-other-node";

        Object value = cache(tier)
                .retrieve("k", () -> CompletableFuture.completedFuture("loaded"))
                .get(10, TimeUnit.SECONDS);

        assertThat(value).isEqualTo("from-other-node");
        assertLockWasTakenAndReleased();
    }

    private void assertLockWasTakenAndReleased() {
        assertThat(acquisitions).hasValue(1);
        assertThat(lockOwner)
                .as("thread id still holding the lock (-1 = released)")
                .hasValue(NOT_HELD);
    }

    // ----- wiring ----------------------------------------------------------

    private org.springframework.cache.Cache cache(Tier tier) {
        RedissonClient redisson = mock(RedissonClient.class, Answers.RETURNS_DEEP_STUBS);
        RAtomicLong generation = mock(RAtomicLong.class);
        when(generation.get()).thenReturn(0L);
        when(generation.getAsync()).thenAnswer(i -> completeOn(writeThread, () -> 0L));
        when(redisson.getAtomicLong(anyString())).thenReturn(generation);

        RBucket<Object> bucket = mock();
        when(bucket.getAsync()).thenAnswer(i -> {
            // First read is the miss that starts the load; the second is the
            // re-check under the lock, answered by another Redis thread.
            boolean recheck = reads.incrementAndGet() > 1;
            return completeOn(recheck ? writeThread : readThread, () -> recheck ? valueOnRecheck : null);
        });
        when(bucket.setAsync(any(), any(Duration.class))).thenAnswer(i -> completeOn(writeThread, () -> null));
        when(redisson.getBucket(anyString())).thenReturn(bucket);

        RedissonLock lock = lock();
        when(redisson.getLock(anyString())).thenReturn(lock);

        InvalidationDispatcher dispatcher = mock(InvalidationDispatcher.class);
        when(dispatcher.getNodeId()).thenReturn("test-node");
        when(dispatcher.publishAsync(any())).thenReturn(CompletableFuture.completedFuture(0L));

        var breaker = CircuitBreakerRegistry.ofDefaults().circuitBreaker(CACHE_NAME);
        var metrics = new SimpleMeterRegistry();
        var keyLog = new KeyLogFormatter(false, "test");
        return switch (tier) {
            case NEAR_CACHE -> new NearCache(
                    new CaffeineCache(CACHE_NAME, Caffeine.newBuilder().recordStats().build(), true),
                    spec(CacheProperties.Tier.NEAR_CACHE), null, redisson, breaker, dispatcher, metrics, keyLog);
            case DISTRIBUTED_ONLY -> new DistributedOnlyCache(CACHE_NAME,
                    spec(CacheProperties.Tier.DISTRIBUTED_ONLY), null, redisson, breaker, dispatcher, metrics, keyLog);
        };
    }

    private RedissonLock lock() {
        RedissonLock lock = mock(RedissonLock.class, Answers.CALLS_REAL_METHODS);
        doAnswer(i -> {
            long threadId = i.getArgument(3);
            return completeOn(readThread, () -> {
                acquisitions.incrementAndGet();
                return lockOwner.compareAndSet(NOT_HELD, threadId);
            });
        }).when(lock).tryLockAsync(anyLong(), anyLong(), any(TimeUnit.class), anyLong());
        doAnswer(i -> {
            long threadId = i.getArgument(0);
            CompletableFuture<Void> result = lockOwner.compareAndSet(threadId, NOT_HELD)
                    ? CompletableFuture.completedFuture(null)
                    : CompletableFuture.failedFuture(new IllegalMonitorStateException(
                            "not locked by thread-id: " + threadId + ", owner: " + lockOwner));
            return new CompletableFutureWrapper<>(result);
        }).when(lock).unlockAsync(anyLong());
        return lock;
    }

    /** Completes on {@code thread} after a short delay, so callbacks run there and not on the caller. */
    private static <T> RFuture<T> completeOn(ExecutorService thread, java.util.function.Supplier<T> value) {
        return new CompletableFutureWrapper<>(CompletableFuture.supplyAsync(value,
                CompletableFuture.delayedExecutor(20, TimeUnit.MILLISECONDS, thread)));
    }

    private static CacheProperties.CacheSpec spec(CacheProperties.Tier tier) {
        return new CacheProperties.CacheSpec(
                tier,
                Duration.ofMinutes(10), 100,
                Duration.ofSeconds(2), Duration.ofSeconds(10),
                CacheProperties.Codec.JSON, null, null, null, 0.0,
                null, null, null, null, null);
    }
}
