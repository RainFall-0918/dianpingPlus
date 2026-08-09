package com.hmdp.task;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.impl.VoucherOrderCloseService;
import com.hmdp.service.impl.VoucherOrderStockCompensator;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Component
public class VoucherOrderCloseTask {

    @Resource
    private VoucherOrderMapper voucherOrderMapper;
    @Resource
    private VoucherOrderCloseService voucherOrderCloseService;
    @Resource
    private VoucherOrderStockCompensator stockCompensator;

    @Value("${voucher-order.close.timeout-minutes:15}")
    private long timeoutMinutes;
    @Value("${voucher-order.close.batch-size:100}")
    private int batchSize;
    @Value("${voucher-order.close.max-batches-per-run:10}")
    private int maxBatchesPerRun;

    @Scheduled(
            initialDelayString = "${voucher-order.close.initial-delay-ms:10000}",
            fixedDelayString = "${voucher-order.close.fixed-delay-ms:30000}"
    )
    public void closeExpiredOrders() {
        LocalDateTime cutoff = LocalDateTime.now().minusMinutes(Math.max(1L, timeoutMinutes));
        closeExpiredOrders(cutoff);
    }

    public int closeExpiredOrders(LocalDateTime cutoff) {
        int safeBatchSize = Math.max(1, batchSize);
        int safeMaxBatches = Math.max(1, maxBatchesPerRun);
        LocalDateTime cursorCreateTime = null;
        Long cursorId = null;
        int closedCount = 0;

        for (int batch = 0; batch < safeMaxBatches; batch++) {
            List<VoucherOrder> candidates = voucherOrderMapper.findExpiredUnpaidOrders(
                    cutoff,
                    cursorCreateTime,
                    cursorId,
                    safeBatchSize
            );
            if (candidates.isEmpty()) {
                break;
            }

            for (VoucherOrder candidate : candidates) {
                boolean closed;
                try {
                    closed = voucherOrderCloseService.closeExpiredOrder(candidate);
                } catch (RuntimeException e) {
                    log.error("Failed to close expired order, orderId={}", candidate.getId(), e);
                    continue;
                }
                if (!closed) {
                    continue;
                }

                closedCount++;
                try {
                    stockCompensator.compensate(candidate);
                } catch (RuntimeException e) {
                    log.error("Closed order but Redis stock compensation failed, orderId={}",
                            candidate.getId(), e);
                }
            }

            VoucherOrder last = candidates.get(candidates.size() - 1);
            cursorCreateTime = last.getCreateTime();
            cursorId = last.getId();
            if (candidates.size() < safeBatchSize) {
                break;
            }
        }
        return closedCount;
    }
}
