package com.hmdp.service.impl;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;

@Slf4j
@Service
public class VoucherOrderCloseService {

    @Resource
    private VoucherOrderMapper voucherOrderMapper;
    @Resource
    private SeckillVoucherMapper seckillVoucherMapper;

    @Transactional(rollbackFor = Exception.class)
    public boolean closeExpiredOrder(VoucherOrder candidate) {
        int closed = voucherOrderMapper.markCanceled(
                candidate.getId(),
                candidate.getVersion()
        );
        if (closed != 1) {
            return false;
        }

        int restored = seckillVoucherMapper.restoreStock(candidate.getVoucherId());
        if (restored == 0) {
            log.debug("Closed order has no seckill stock row, orderId={}, voucherId={}",
                    candidate.getId(), candidate.getVoucherId());
        }
        return true;
    }
}
