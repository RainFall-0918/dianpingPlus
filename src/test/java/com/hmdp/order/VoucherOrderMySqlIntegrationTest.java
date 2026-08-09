package com.hmdp.order;

import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.VoucherOrderCloseService;
import com.hmdp.task.VoucherOrderCloseTask;
import com.hmdp.utils.UserHolder;
import com.hmdp.utils.constants.RedisConstants;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfEnvironmentVariable(named = "RUN_MYSQL_INTEGRATION_TESTS", matches = "true")
@SpringBootTest(properties = {
        "spring.datasource.url=${TEST_MYSQL_URL:jdbc:mysql://127.0.0.1:3306/db_hmdp_order_test?allowPublicKeyRetrieval=true&useSSL=false&serverTimezone=Asia/Shanghai&createDatabaseIfNotExist=true}",
        "spring.datasource.password=${TEST_MYSQL_PASSWORD:REDACTED}",
        "spring.datasource.initialization-mode=always",
        "spring.datasource.schema=classpath:db/hmdp.sql",
        "spring.redis.password=${TEST_REDIS_PASSWORD:}",
        "spring.redis.database=${TEST_REDIS_DATABASE:15}",
        "spring.kafka.listener.auto-startup=false",
        "seckill.publisher.initial-delay-ms=3600000",
        "voucher-order.close.initial-delay-ms=3600000"
})
class VoucherOrderMySqlIntegrationTest {

    private static final AtomicLong IDS = new AtomicLong(8_800_000_000_000_000L);
    private static final int INITIAL_STOCK = 10;

    @Autowired
    private JdbcTemplate jdbcTemplate;
    @Autowired
    private VoucherOrderMapper voucherOrderMapper;
    @Autowired
    private IVoucherOrderService voucherOrderService;
    @Autowired
    private VoucherOrderCloseService closeService;
    @Autowired
    private VoucherOrderCloseTask closeTask;
    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    private final List<Long> orderIds = new ArrayList<>();
    private final List<Long> voucherIds = new ArrayList<>();

    @AfterEach
    void cleanUp() {
        UserHolder.removeUser();
        for (Long orderId : orderIds) {
            jdbcTemplate.update("DELETE FROM tb_voucher_order WHERE id = ?", orderId);
            stringRedisTemplate.delete(RedisConstants.SECKILL_CLOSE_COMPENSATED_KEY + orderId);
        }
        for (Long voucherId : voucherIds) {
            jdbcTemplate.update("DELETE FROM tb_seckill_voucher WHERE voucher_id = ?", voucherId);
            stringRedisTemplate.delete(RedisConstants.SECKILL_STOCK_KEY + voucherId);
        }
    }

    @Test
    void paymentRequiresOwnershipAndIsIdempotent() {
        LocalDateTime now = LocalDateTime.now();
        TestOrder own = insertOrder(1, 0, now.minusMinutes(1));
        TestOrder other = insertOrder(1, 0, now.minusMinutes(1));
        login(own.userId);

        Result firstPayment = voucherOrderService.payVoucherOrder(own.orderId);
        VoucherOrder paid = voucherOrderMapper.selectById(own.orderId);
        Result repeatedPayment = voucherOrderService.payVoucherOrder(own.orderId);
        VoucherOrder paidAgain = voucherOrderMapper.selectById(own.orderId);
        Result otherUsersOrder = voucherOrderService.payVoucherOrder(other.orderId);

        assertTrue(firstPayment.getSuccess());
        assertTrue(repeatedPayment.getSuccess());
        assertEquals(2, paid.getStatus());
        assertEquals(1, paid.getVersion());
        assertNotNull(paid.getPayTime());
        assertEquals(paid.getVersion(), paidAgain.getVersion());
        assertEquals(paid.getPayTime(), paidAgain.getPayTime());
        assertFalse(otherUsersOrder.getSuccess());
        assertEquals(1, voucherOrderMapper.selectById(other.orderId).getStatus());
    }

    @Test
    void timeoutTaskScansBatchesAndNeverClosesPaidOrYoungOrders() {
        LocalDateTime cutoff = LocalDateTime.now().minusMinutes(15);
        TestOrder first = insertOrder(1, 0, cutoff.minusMinutes(3));
        TestOrder second = insertOrder(1, 0, cutoff.minusMinutes(2));
        TestOrder third = insertOrder(1, 0, cutoff.minusMinutes(1));
        TestOrder paid = insertOrder(2, 1, cutoff.minusMinutes(4));
        TestOrder young = insertOrder(1, 0, cutoff.plusMinutes(1));
        initializeRedisStock(first, second, third);
        ReflectionTestUtils.setField(closeTask, "batchSize", 2);
        ReflectionTestUtils.setField(closeTask, "maxBatchesPerRun", 3);

        assertEquals(3, closeTask.closeExpiredOrders(cutoff));
        assertEquals(0, closeTask.closeExpiredOrders(cutoff));

        assertCanceledWithOneStockRestore(first);
        assertCanceledWithOneStockRestore(second);
        assertCanceledWithOneStockRestore(third);
        assertEquals(2, voucherOrderMapper.selectById(paid.orderId).getStatus());
        assertEquals(INITIAL_STOCK, stockOf(paid.voucherId));
        assertEquals(1, voucherOrderMapper.selectById(young.orderId).getStatus());
        assertEquals(INITIAL_STOCK, stockOf(young.voucherId));
    }

    @Test
    void paymentAndCloseRaceHasExactlyOneWinner() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 30; round++) {
                TestOrder testOrder = insertOrder(1, 0, LocalDateTime.now().minusMinutes(20));
                VoucherOrder snapshot = voucherOrderMapper.selectById(testOrder.orderId);
                CyclicBarrier start = new CyclicBarrier(2);

                Future<Integer> payment = executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    return voucherOrderMapper.markPaid(
                            snapshot.getId(),
                            snapshot.getUserId(),
                            snapshot.getVersion(),
                            LocalDateTime.now()
                    );
                });
                Future<Boolean> closing = executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    return closeService.closeExpiredOrder(snapshot);
                });

                int paymentWins = payment.get(10, TimeUnit.SECONDS);
                int closeWins = closing.get(10, TimeUnit.SECONDS) ? 1 : 0;
                VoucherOrder finalOrder = voucherOrderMapper.selectById(testOrder.orderId);

                assertEquals(1, paymentWins + closeWins, "round " + round);
                assertEquals(1, finalOrder.getVersion(), "round " + round);
                assertTrue(finalOrder.getStatus() == 2 || finalOrder.getStatus() == 4,
                        "round " + round);
                int expectedStock = finalOrder.getStatus() == 4
                        ? INITIAL_STOCK + 1
                        : INITIAL_STOCK;
                assertEquals(expectedStock, stockOf(testOrder.voucherId), "round " + round);
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private TestOrder insertOrder(int status, int version, LocalDateTime createTime) {
        long orderId = IDS.incrementAndGet();
        long voucherId = IDS.incrementAndGet();
        long userId = IDS.incrementAndGet();
        orderIds.add(orderId);
        voucherIds.add(voucherId);
        jdbcTemplate.update(
                "INSERT INTO tb_seckill_voucher " +
                        "(voucher_id, stock, begin_time, end_time) VALUES (?, ?, ?, ?)",
                voucherId,
                INITIAL_STOCK,
                Timestamp.valueOf(createTime.minusDays(1)),
                Timestamp.valueOf(createTime.plusDays(1))
        );
        jdbcTemplate.update(
                "INSERT INTO tb_voucher_order " +
                        "(id, user_id, voucher_id, status, version, create_time) " +
                        "VALUES (?, ?, ?, ?, ?, ?)",
                orderId,
                userId,
                voucherId,
                status,
                version,
                Timestamp.valueOf(createTime)
        );
        return new TestOrder(orderId, userId, voucherId);
    }

    private void initializeRedisStock(TestOrder... orders) {
        for (TestOrder order : orders) {
            stringRedisTemplate.opsForHash().put(
                    RedisConstants.SECKILL_STOCK_KEY + order.voucherId,
                    "stock",
                    String.valueOf(INITIAL_STOCK)
            );
        }
    }

    private void assertCanceledWithOneStockRestore(TestOrder order) {
        VoucherOrder canceled = voucherOrderMapper.selectById(order.orderId);
        assertEquals(4, canceled.getStatus());
        assertEquals(1, canceled.getVersion());
        assertEquals(INITIAL_STOCK + 1, stockOf(order.voucherId));
        Object redisStock = stringRedisTemplate.opsForHash().get(
                RedisConstants.SECKILL_STOCK_KEY + order.voucherId,
                "stock"
        );
        assertEquals(String.valueOf(INITIAL_STOCK + 1), redisStock);
    }

    private int stockOf(Long voucherId) {
        Integer stock = jdbcTemplate.queryForObject(
                "SELECT stock FROM tb_seckill_voucher WHERE voucher_id = ?",
                Integer.class,
                voucherId
        );
        assertNotNull(stock);
        return stock;
    }

    private static void login(Long userId) {
        UserDTO user = new UserDTO();
        user.setId(userId);
        UserHolder.saveUser(user);
    }

    private static final class TestOrder {
        private final Long orderId;
        private final Long userId;
        private final Long voucherId;

        private TestOrder(Long orderId, Long userId, Long voucherId) {
            this.orderId = orderId;
            this.userId = userId;
            this.voucherId = voucherId;
        }
    }
}
