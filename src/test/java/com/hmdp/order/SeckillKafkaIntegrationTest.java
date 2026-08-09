package com.hmdp.order;

import com.hmdp.config.KafkaConfig;
import com.hmdp.dto.SeckillMessage;
import com.hmdp.service.impl.SeckillMessagePublisher;
import com.hmdp.utils.constants.RedisConstants;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfEnvironmentVariable(named = "RUN_KAFKA_INTEGRATION_TESTS", matches = "true")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(properties = {
        "spring.datasource.url=${TEST_MYSQL_URL:jdbc:mysql://127.0.0.1:3306/db_hmdp_order_test?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=Asia/Shanghai&createDatabaseIfNotExist=true}",
        "spring.datasource.password=${TEST_MYSQL_PASSWORD:REDACTED}",
        "spring.datasource.initialization-mode=always",
        "spring.datasource.schema=classpath:db/hmdp.sql",
        "spring.redis.password=${TEST_REDIS_PASSWORD:}",
        "spring.redis.database=${TEST_REDIS_DATABASE:15}",
        "spring.kafka.bootstrap-servers=${TEST_KAFKA_BOOTSTRAP_SERVERS:127.0.0.1:9092}",
        "seckill.publisher.initial-delay-ms=3600000",
        "seckill.publisher.retry-delay-ms=1000",
        "voucher-order.close.initial-delay-ms=3600000"
})
class SeckillKafkaIntegrationTest {

    private static final long WAIT_SECONDS = 30L;

    @Autowired
    private JdbcTemplate jdbcTemplate;
    @Autowired
    private StringRedisTemplate stringRedisTemplate;
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;
    @Autowired
    private SeckillMessagePublisher messagePublisher;

    private final List<Long> orderIds = new ArrayList<>();
    private final List<Long> voucherIds = new ArrayList<>();

    @AfterEach
    void cleanUp() {
        for (Long orderId : orderIds) {
            jdbcTemplate.update("DELETE FROM tb_voucher_order WHERE id = ?", orderId);
            stringRedisTemplate.delete(RedisConstants.SECKILL_PENDING_KEY + orderId);
            stringRedisTemplate.opsForZSet().remove(
                    RedisConstants.SECKILL_PENDING_INDEX_KEY,
                    String.valueOf(orderId)
            );
        }
        for (Long voucherId : voucherIds) {
            jdbcTemplate.update("DELETE FROM tb_seckill_voucher WHERE voucher_id = ?", voucherId);
        }
    }

    @Test
    void pendingRetryPublishesOrderAndCleansPendingState() throws Exception {
        TestIds ids = newIds();
        insertVoucher(ids.voucherId, 2);
        writePending(ids);

        messagePublisher.retryPendingOrders();

        await(() -> countOrder(ids.orderId) == 1
                && !Boolean.TRUE.equals(stringRedisTemplate.hasKey(pendingKey(ids.orderId)))
                && stringRedisTemplate.opsForZSet().score(
                        RedisConstants.SECKILL_PENDING_INDEX_KEY,
                        String.valueOf(ids.orderId)
                ) == null);

        assertEquals(1, countOrder(ids.orderId));
        assertEquals(1, stockOf(ids.voucherId));
        assertFalse(Boolean.TRUE.equals(stringRedisTemplate.hasKey(pendingKey(ids.orderId))));
        assertNull(stringRedisTemplate.opsForZSet().score(
                RedisConstants.SECKILL_PENDING_INDEX_KEY,
                String.valueOf(ids.orderId)
        ));
    }

    @Test
    void redeliveryCreatesOneOrderAndDecrementsStockOnce() throws Exception {
        TestIds duplicate = newIds();
        TestIds marker = newIdsForVoucher(duplicate.voucherId);
        insertVoucher(duplicate.voucherId, 3);
        SeckillMessage repeatedMessage = message(duplicate);
        String partitionKey = String.valueOf(duplicate.orderId);

        kafkaTemplate.send(KafkaConfig.SECKILL_ORDER_TOPIC, partitionKey, repeatedMessage)
                .get(WAIT_SECONDS, TimeUnit.SECONDS);
        kafkaTemplate.send(KafkaConfig.SECKILL_ORDER_TOPIC, partitionKey, repeatedMessage)
                .get(WAIT_SECONDS, TimeUnit.SECONDS);
        kafkaTemplate.send(KafkaConfig.SECKILL_ORDER_TOPIC, partitionKey, message(marker))
                .get(WAIT_SECONDS, TimeUnit.SECONDS);

        // The marker uses the same Kafka key, so its row proves both earlier deliveries were consumed.
        await(() -> countOrder(marker.orderId) == 1);

        assertEquals(1, countOrder(duplicate.orderId));
        assertEquals(2, countOrdersForVoucher(duplicate.voucherId));
        assertEquals(1, stockOf(duplicate.voucherId));
    }

    @Test
    void failedOrderIsPublishedToDeadLetterTopic() throws Exception {
        TestIds invalid = newIds();
        String key = String.valueOf(invalid.orderId);

        try (KafkaConsumer<String, byte[]> consumer = deadLetterConsumer()) {
            consumer.subscribe(Collections.singletonList(KafkaConfig.SECKILL_ORDER_DLT_TOPIC));
            awaitAssignment(consumer);
            consumer.seekToEnd(consumer.assignment());

            kafkaTemplate.send(KafkaConfig.SECKILL_ORDER_TOPIC, key, message(invalid))
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);

            ConsumerRecord<String, byte[]> record = awaitRecord(consumer, key);
            assertNotNull(record);
            assertEquals(KafkaConfig.SECKILL_ORDER_DLT_TOPIC, record.topic());
            assertEquals(key, record.key());
            assertTrue(record.value().length > 0);
            assertEquals(0, countOrder(invalid.orderId));
        }
    }

    private void writePending(TestIds ids) {
        String pendingKey = pendingKey(ids.orderId);
        stringRedisTemplate.opsForHash().put(pendingKey, "userId", String.valueOf(ids.userId));
        stringRedisTemplate.opsForHash().put(pendingKey, "voucherId", String.valueOf(ids.voucherId));
        stringRedisTemplate.opsForHash().put(pendingKey, "orderId", String.valueOf(ids.orderId));
        stringRedisTemplate.opsForZSet().add(
                RedisConstants.SECKILL_PENDING_INDEX_KEY,
                String.valueOf(ids.orderId),
                Instant.now().getEpochSecond() - 1L
        );
    }

    private void insertVoucher(long voucherId, int stock) {
        LocalDateTime now = LocalDateTime.now();
        jdbcTemplate.update(
                "INSERT INTO tb_seckill_voucher " +
                        "(voucher_id, stock, begin_time, end_time) VALUES (?, ?, ?, ?)",
                voucherId,
                stock,
                Timestamp.valueOf(now.minusDays(1)),
                Timestamp.valueOf(now.plusDays(1))
        );
    }

    private int countOrder(long orderId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE id = ?",
                Integer.class,
                orderId
        );
        return count == null ? 0 : count;
    }

    private int countOrdersForVoucher(long voucherId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id = ?",
                Integer.class,
                voucherId
        );
        return count == null ? 0 : count;
    }

    private int stockOf(long voucherId) {
        Integer stock = jdbcTemplate.queryForObject(
                "SELECT stock FROM tb_seckill_voucher WHERE voucher_id = ?",
                Integer.class,
                voucherId
        );
        assertNotNull(stock);
        return stock;
    }

    private KafkaConsumer<String, byte[]> deadLetterConsumer() {
        Properties properties = new Properties();
        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                environment("TEST_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
        );
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "seckill-dlt-test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return new KafkaConsumer<>(properties);
    }

    private void awaitAssignment(KafkaConsumer<String, byte[]> consumer) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (consumer.assignment().isEmpty() && System.nanoTime() < deadline) {
            consumer.poll(Duration.ofMillis(100));
        }
        assertFalse(consumer.assignment().isEmpty(), "DLT consumer did not receive a partition assignment");
    }

    private ConsumerRecord<String, byte[]> awaitRecord(
            KafkaConsumer<String, byte[]> consumer,
            String expectedKey) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, byte[]> record : records) {
                if (expectedKey.equals(record.key())) {
                    return record;
                }
            }
        }
        return null;
    }

    private void await(CheckedCondition condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (System.nanoTime() < deadline) {
            if (condition.evaluate()) {
                return;
            }
            Thread.sleep(100L);
        }
        assertTrue(condition.evaluate(), "condition was not met within " + WAIT_SECONDS + " seconds");
    }

    private TestIds newIds() {
        long base = 8_900_000_000_000_000L + Math.abs(UUID.randomUUID().getMostSignificantBits() % 10_000_000L) * 10L;
        TestIds ids = new TestIds(base + 1L, base + 2L, base + 3L);
        track(ids);
        return ids;
    }

    private TestIds newIdsForVoucher(long voucherId) {
        long base = 8_910_000_000_000_000L + Math.abs(UUID.randomUUID().getLeastSignificantBits() % 10_000_000L) * 10L;
        TestIds ids = new TestIds(base + 1L, base + 2L, voucherId);
        orderIds.add(ids.orderId);
        return ids;
    }

    private void track(TestIds ids) {
        orderIds.add(ids.orderId);
        voucherIds.add(ids.voucherId);
    }

    private static SeckillMessage message(TestIds ids) {
        return new SeckillMessage(ids.userId, ids.voucherId, ids.orderId);
    }

    private static String pendingKey(long orderId) {
        return RedisConstants.SECKILL_PENDING_KEY + orderId;
    }

    private static String environment(String key, String defaultValue) {
        String value = System.getenv(key);
        return value == null || value.trim().isEmpty() ? defaultValue : value;
    }

    @FunctionalInterface
    private interface CheckedCondition {
        boolean evaluate() throws Exception;
    }

    private static final class TestIds {
        private final long orderId;
        private final long userId;
        private final long voucherId;

        private TestIds(long orderId, long userId, long voucherId) {
            this.orderId = orderId;
            this.userId = userId;
            this.voucherId = voucherId;
        }
    }
}
