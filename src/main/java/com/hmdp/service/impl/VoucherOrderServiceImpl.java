package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.dto.SeckillMessage;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Voucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.IVoucherService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import com.hmdp.utils.constants.RedisConstants;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.time.ZoneId;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder>
        implements IVoucherOrderService {

    private static final ZoneId SECKILL_ZONE = ZoneId.of("Asia/Shanghai");
    private static final DefaultRedisScript<Long> ADVANCED_SECKILL_SCRIPT;

    static {
        ADVANCED_SECKILL_SCRIPT = new DefaultRedisScript<>();
        ADVANCED_SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill_advance.lua"));
        ADVANCED_SECKILL_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private IVoucherService voucherService;
    @Resource
    private SeckillMessagePublisher seckillMessagePublisher;

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");

        Long result = stringRedisTemplate.execute(
                ADVANCED_SECKILL_SCRIPT,
                Arrays.asList(
                        RedisConstants.SECKILL_STOCK_KEY + voucherId,
                        RedisConstants.SECKILL_ORDER_KEY + voucherId,
                        RedisConstants.SECKILL_PENDING_KEY + orderId,
                        RedisConstants.SECKILL_PENDING_INDEX_KEY
                ),
                voucherId.toString(),
                userId.toString(),
                String.valueOf(orderId)
        );
        if (result == null) {
            return Result.fail("Seckill service is temporarily unavailable");
        }

        switch (result.intValue()) {
            case 0:
                seckillMessagePublisher.publish(new SeckillMessage(userId, voucherId, orderId));
                return Result.ok(orderId);
            case 1:
                return Result.fail("Insufficient stock");
            case 2:
                return Result.fail("Duplicate order is not allowed");
            case 3:
                return Result.fail("Seckill information does not exist");
            case 4:
                return Result.fail("Seckill has not started");
            case 5:
                return Result.fail("Seckill has ended");
            default:
                log.error("Unexpected seckill script result: {}", result);
                return Result.fail("Seckill service is temporarily unavailable");
        }
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Result payVoucherOrder(Long orderId) {
        Long userId = UserHolder.getUser().getId();
        VoucherOrder order = query()
                .eq("id", orderId)
                .eq("user_id", userId)
                .one();
        if (order == null) {
            return Result.fail("Order does not exist");
        }
        if (Integer.valueOf(2).equals(order.getStatus())) {
            return Result.ok();
        }
        if (!Integer.valueOf(1).equals(order.getStatus())) {
            return Result.fail("Order is not awaiting payment");
        }

        int updated = baseMapper.markPaid(
                orderId,
                userId,
                order.getVersion(),
                LocalDateTime.now()
        );
        if (updated == 1) {
            return Result.ok();
        }

        VoucherOrder latest = query()
                .eq("id", orderId)
                .eq("user_id", userId)
                .one();
        if (latest != null && Integer.valueOf(2).equals(latest.getStatus())) {
            return Result.ok();
        }
        return Result.fail("Order status has changed");
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void createVoucherOrder(SeckillMessage message) {
        Long userId = message.getUserId();
        Long voucherId = message.getVoucherId();
        Long orderId = message.getOrderId();

        RLock redisLock = redissonClient.getLock("lock:order:" + userId + ":" + voucherId);
        boolean locked;
        try {
            locked = redisLock.tryLock(3, 10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while acquiring the order lock", e);
        }
        if (!locked) {
            throw new IllegalStateException("Could not acquire the order lock: " + orderId);
        }

        try {
            if (query().eq("id", orderId).count() > 0) {
                log.info("Seckill order already exists, orderId={}", orderId);
                return;
            }
            if (query().eq("user_id", userId).eq("voucher_id", voucherId).count() > 0) {
                log.info("User already owns this voucher, userId={}, voucherId={}", userId, voucherId);
                return;
            }

            boolean stockUpdated = seckillVoucherService.update()
                    .setSql("stock = stock - 1")
                    .eq("voucher_id", voucherId)
                    .gt("stock", 0)
                    .update();
            if (!stockUpdated) {
                throw new IllegalStateException("Database stock is insufficient for voucher " + voucherId);
            }

            VoucherOrder voucherOrder = new VoucherOrder();
            voucherOrder.setId(orderId);
            voucherOrder.setUserId(userId);
            voucherOrder.setVoucherId(voucherId);
            if (!save(voucherOrder)) {
                throw new IllegalStateException("Failed to create voucher order " + orderId);
            }

            log.info("Seckill order created, orderId={}", orderId);
        } finally {
            if (redisLock.isHeldByCurrentThread()) {
                redisLock.unlock();
            }
        }
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void addSeckillVoucher(Voucher voucher) {
        voucherService.save(voucher);

        SeckillVoucher seckillVoucher = new SeckillVoucher();
        seckillVoucher.setVoucherId(voucher.getId());
        seckillVoucher.setStock(voucher.getStock());
        seckillVoucher.setBeginTime(voucher.getBeginTime());
        seckillVoucher.setEndTime(voucher.getEndTime());
        seckillVoucherService.save(seckillVoucher);

        writeSeckillStock(voucher);
    }

    private void writeSeckillStock(Voucher voucher) {
        String stockKey = RedisConstants.SECKILL_STOCK_KEY + voucher.getId();
        Map<String, String> stockInfo = new HashMap<>();
        stockInfo.put("stock", String.valueOf(voucher.getStock()));
        stockInfo.put("beginTime", String.valueOf(
                voucher.getBeginTime().atZone(SECKILL_ZONE).toEpochSecond()
        ));
        stockInfo.put("endTime", String.valueOf(
                voucher.getEndTime().atZone(SECKILL_ZONE).toEpochSecond()
        ));

        stringRedisTemplate.delete(stockKey);
        stringRedisTemplate.opsForHash().putAll(stockKey, stockInfo);
        stringRedisTemplate.expireAt(
                stockKey,
                Date.from(voucher.getEndTime().plusDays(1).atZone(SECKILL_ZONE).toInstant())
        );
    }
}
