package com.hmdp.service.impl;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.utils.constants.RedisConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.util.Arrays;

@Slf4j
@Component
public class VoucherOrderStockCompensator {

    private static final DefaultRedisScript<Long> RESTORE_STOCK_SCRIPT;

    static {
        RESTORE_STOCK_SCRIPT = new DefaultRedisScript<>();
        RESTORE_STOCK_SCRIPT.setLocation(new ClassPathResource("restore_closed_order_stock.lua"));
        RESTORE_STOCK_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    public boolean compensate(VoucherOrder order) {
        Long result = stringRedisTemplate.execute(
                RESTORE_STOCK_SCRIPT,
                Arrays.asList(
                        RedisConstants.SECKILL_STOCK_KEY + order.getVoucherId(),
                        RedisConstants.SECKILL_CLOSE_COMPENSATED_KEY + order.getId()
                ),
                String.valueOf(RedisConstants.SECKILL_CLOSE_COMPENSATED_TTL_SECONDS)
        );
        boolean compensated = Long.valueOf(1L).equals(result);
        if (compensated) {
            log.info("Restored Redis stock for closed order, orderId={}", order.getId());
        }
        return compensated;
    }
}
