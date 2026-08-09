package com.hmdp.order;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.hmdp.utils.constants.RedisConstants.SECKILL_ORDER_KEY;
import static com.hmdp.utils.constants.RedisConstants.SECKILL_PENDING_INDEX_KEY;
import static com.hmdp.utils.constants.RedisConstants.SECKILL_PENDING_KEY;
import static com.hmdp.utils.constants.RedisConstants.SECKILL_STOCK_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfEnvironmentVariable(named = "RUN_REDIS_INTEGRATION_TESTS", matches = "true")
class SeckillLuaRedisIntegrationTest {

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = new DefaultRedisScript<>();

    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate redisTemplate;

    static {
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill_advance.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }

    @BeforeAll
    static void connectToRedis() {
        RedisStandaloneConfiguration configuration = new RedisStandaloneConfiguration(
                environment("TEST_REDIS_HOST", "127.0.0.1"),
                Integer.parseInt(environment("TEST_REDIS_PORT", "6379"))
        );
        String password = environment("TEST_REDIS_PASSWORD", "");
        if (!password.isEmpty()) {
            configuration.setPassword(password);
        }
        configuration.setDatabase(Integer.parseInt(environment("TEST_REDIS_DATABASE", "15")));

        connectionFactory = new LettuceConnectionFactory(configuration);
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
    }

    @AfterAll
    static void disconnectFromRedis() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
    }

    @BeforeEach
    void clearIsolatedDatabase() {
        RedisConnection connection = connectionFactory.getConnection();
        try {
            connection.flushDb();
        } finally {
            connection.close();
        }
    }

    @Test
    void concurrentRequestsNeverOversell() throws Exception {
        long voucherId = 91_001L;
        int stock = 20;
        int requests = 100;
        initializeVoucher(voucherId, stock, -60L, 600L);

        ExecutorService executor = Executors.newFixedThreadPool(24);
        CountDownLatch start = new CountDownLatch(1);
        try {
            @SuppressWarnings("unchecked")
            Future<Long>[] results = new Future[requests];
            for (int i = 0; i < requests; i++) {
                final long userId = 100_000L + i;
                final long orderId = 200_000L + i;
                results[i] = executor.submit(() -> {
                    start.await();
                    return execute(voucherId, userId, orderId);
                });
            }

            start.countDown();
            int accepted = 0;
            int soldOut = 0;
            for (Future<Long> result : results) {
                long code = result.get(10, TimeUnit.SECONDS);
                if (code == 0L) {
                    accepted++;
                } else if (code == 1L) {
                    soldOut++;
                }
            }

            assertEquals(stock, accepted);
            assertEquals(requests - stock, soldOut);
            assertEquals("0", redisTemplate.opsForHash().get(stockKey(voucherId), "stock"));
            assertEquals(Long.valueOf(stock), redisTemplate.opsForSet().size(orderKey(voucherId)));
            assertEquals(Long.valueOf(stock), redisTemplate.opsForZSet().size(SECKILL_PENDING_INDEX_KEY));
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void sameUserCanPlaceOnlyOneOrder() {
        long voucherId = 91_002L;
        long userId = 300_001L;
        initializeVoucher(voucherId, 2, -60L, 600L);

        assertEquals(Long.valueOf(0L), execute(voucherId, userId, 400_001L));
        assertEquals(Long.valueOf(2L), execute(voucherId, userId, 400_002L));

        assertEquals("1", redisTemplate.opsForHash().get(stockKey(voucherId), "stock"));
        assertEquals(Long.valueOf(1L), redisTemplate.opsForSet().size(orderKey(voucherId)));
        assertEquals(Boolean.TRUE, redisTemplate.hasKey(SECKILL_PENDING_KEY + 400_001L));
        assertEquals(Boolean.FALSE, redisTemplate.hasKey(SECKILL_PENDING_KEY + 400_002L));
    }

    @Test
    void rejectsMissingFutureAndExpiredVoucherData() {
        long now = Instant.now().getEpochSecond();

        assertEquals(Long.valueOf(3L), execute(91_003L, 1L, 1L));

        writeVoucher(91_004L, 1, now + 60L, now + 600L);
        assertEquals(Long.valueOf(4L), execute(91_004L, 1L, 2L));

        writeVoucher(91_005L, 1, now - 600L, now - 1L);
        assertEquals(Long.valueOf(5L), execute(91_005L, 1L, 3L));
    }

    private Long execute(long voucherId, long userId, long orderId) {
        List<String> keys = Arrays.asList(
                stockKey(voucherId),
                orderKey(voucherId),
                SECKILL_PENDING_KEY + orderId,
                SECKILL_PENDING_INDEX_KEY
        );
        return redisTemplate.execute(
                SECKILL_SCRIPT,
                keys,
                String.valueOf(voucherId),
                String.valueOf(userId),
                String.valueOf(orderId)
        );
    }

    private void initializeVoucher(long voucherId, int stock, long beginOffset, long endOffset) {
        long now = Instant.now().getEpochSecond();
        writeVoucher(voucherId, stock, now + beginOffset, now + endOffset);
    }

    private void writeVoucher(long voucherId, int stock, long beginTime, long endTime) {
        Map<String, String> values = new HashMap<>();
        values.put("stock", String.valueOf(stock));
        values.put("beginTime", String.valueOf(beginTime));
        values.put("endTime", String.valueOf(endTime));
        redisTemplate.opsForHash().putAll(stockKey(voucherId), values);
    }

    private String stockKey(long voucherId) {
        return SECKILL_STOCK_KEY + voucherId;
    }

    private String orderKey(long voucherId) {
        return SECKILL_ORDER_KEY + voucherId;
    }

    private static String environment(String key, String defaultValue) {
        String value = System.getenv(key);
        return value == null || value.trim().isEmpty() ? defaultValue : value;
    }
}
