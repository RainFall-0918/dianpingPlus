package com.hmdp.utils;

import cn.hutool.json.JSONUtil;
import com.hmdp.entity.Shop;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.hmdp.utils.constants.RedisConstants.CACHE_NULL_TTL;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CacheClientTest {

    private static final String KEY_PREFIX = "cache:shop:";
    private static final String KEY = KEY_PREFIX + "1";

    private final Map<String, String> redisStore = new ConcurrentHashMap<>();

    private StringRedisTemplate redisTemplate;
    private ValueOperations<String, String> valueOperations;
    private CacheClient cacheClient;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redisTemplate = mock(StringRedisTemplate.class);
        valueOperations = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(anyString()))
                .thenAnswer(invocation -> redisStore.get(invocation.getArgument(0)));
        doAnswer(invocation -> {
            redisStore.put(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(valueOperations).set(anyString(), anyString());
        doAnswer(invocation -> {
            redisStore.put(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(valueOperations).set(anyString(), anyString(), anyLong(), any(TimeUnit.class));
        when(valueOperations.setIfAbsent(anyString(), anyString(), anyLong(), any(TimeUnit.class)))
                .thenAnswer(invocation -> redisStore.putIfAbsent(
                        invocation.getArgument(0), invocation.getArgument(1)) == null);
        when(redisTemplate.delete(anyString()))
                .thenAnswer(invocation -> redisStore.remove(invocation.getArgument(0)) != null);
        cacheClient = new CacheClient(redisTemplate);
    }

    @AfterEach
    void tearDown() {
        cacheClient.shutdown();
    }

    @Test
    void dbFallbackPopulatesBothLevelsAndNextQueryHitsL1() {
        AtomicInteger dbQueries = new AtomicInteger();
        Function<Long, Shop> fallback = id -> {
            dbQueries.incrementAndGet();
            return shop(id, "db-shop");
        };

        Shop first = query(cacheClient, fallback);
        Shop second = query(cacheClient, fallback);

        assertEquals("db-shop", first.getName());
        assertEquals("db-shop", second.getName());
        assertEquals(1, dbQueries.get());
        assertNotNull(redisStore.get(KEY));
        assertTrue(JSONUtil.parseObj(redisStore.get(KEY)).containsKey("expireTime"));
        verify(valueOperations).set(eq(KEY), anyString(), eq(60L), eq(TimeUnit.MINUTES));
        verify(valueOperations, times(1)).get(KEY);
    }

    @Test
    void freshRedisValueHitsL2AndPromotesToL1() {
        redisStore.put(KEY, logicalJson(shop(1L, "redis-shop"), LocalDateTime.now().plusMinutes(5)));
        AtomicInteger dbQueries = new AtomicInteger();
        Function<Long, Shop> fallback = id -> {
            dbQueries.incrementAndGet();
            return shop(id, "db-shop");
        };

        Shop first = query(cacheClient, fallback);
        Shop second = query(cacheClient, fallback);

        assertEquals("redis-shop", first.getName());
        assertEquals("redis-shop", second.getName());
        assertEquals(0, dbQueries.get());
        verify(valueOperations, times(1)).get(KEY);
    }

    @Test
    void missingShopWritesRedisEmptyValue() {
        AtomicInteger dbQueries = new AtomicInteger();
        Function<Long, Shop> fallback = id -> {
            dbQueries.incrementAndGet();
            return null;
        };

        Shop first = query(cacheClient, fallback);
        Shop second = query(cacheClient, fallback);

        assertNull(first);
        assertNull(second);
        assertEquals(1, dbQueries.get());
        assertEquals("", redisStore.get(KEY));
        verify(valueOperations).set(KEY, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
    }

    @Test
    void expiredValueIsReturnedWhenRebuildLockFails() {
        redisStore.put(KEY, logicalJson(shop(1L, "stale-shop"), LocalDateTime.now().minusSeconds(1)));
        when(valueOperations.setIfAbsent(anyString(), anyString(), anyLong(), any(TimeUnit.class)))
                .thenThrow(new IllegalStateException("Redis lock unavailable"));
        AtomicInteger dbQueries = new AtomicInteger();

        Shop result = query(cacheClient, id -> {
            dbQueries.incrementAndGet();
            return shop(id, "db-shop");
        });

        assertEquals("stale-shop", result.getName());
        assertEquals(0, dbQueries.get());
    }

    @Test
    void expiredValueTriggersOnlyOneAsyncRebuild() throws Exception {
        redisStore.put(KEY, logicalJson(shop(1L, "stale-shop"), LocalDateTime.now().minusSeconds(1)));
        int requestCount = 16;
        CountDownLatch startRequests = new CountDownLatch(1);
        CountDownLatch rebuildStarted = new CountDownLatch(1);
        CountDownLatch allowRebuild = new CountDownLatch(1);
        AtomicInteger rebuilds = new AtomicInteger();
        Function<Long, Shop> fallback = id -> {
            rebuilds.incrementAndGet();
            rebuildStarted.countDown();
            try {
                if (!allowRebuild.await(2, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to finish rebuild");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return shop(id, "rebuilt-shop");
        };

        ExecutorService callers = Executors.newFixedThreadPool(requestCount);
        try {
            List<Future<Shop>> responses = new ArrayList<>();
            for (int i = 0; i < requestCount; i++) {
                responses.add(callers.submit(() -> {
                    startRequests.await();
                    return query(cacheClient, fallback);
                }));
            }

            startRequests.countDown();
            assertTrue(rebuildStarted.await(1, TimeUnit.SECONDS));
            for (Future<Shop> response : responses) {
                assertEquals("stale-shop", response.get(1, TimeUnit.SECONDS).getName());
            }
            assertEquals(1, rebuilds.get());

            allowRebuild.countDown();
            awaitRedisValue("rebuilt-shop");
            assertEquals(1, rebuilds.get());
        } finally {
            allowRebuild.countDown();
            callers.shutdownNow();
        }
    }

    private Shop query(CacheClient client, Function<Long, Shop> fallback) {
        return client.queryWithLogicalExpire(
                KEY_PREFIX, 1L, Shop.class, fallback, 30L, TimeUnit.MINUTES);
    }

    private String logicalJson(Shop value, LocalDateTime expireTime) {
        RedisData redisData = new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(expireTime);
        return JSONUtil.toJsonStr(redisData);
    }

    private Shop shop(Long id, String name) {
        return new Shop().setId(id).setName(name);
    }

    private void awaitRedisValue(String expectedName) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (System.nanoTime() < deadline) {
            String json = redisStore.get(KEY);
            if (json != null && json.contains(expectedName)) {
                return;
            }
            Thread.sleep(10L);
        }
        throw new AssertionError("Redis value was not rebuilt in time");
    }
}
