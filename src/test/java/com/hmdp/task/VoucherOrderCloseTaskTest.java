package com.hmdp.task;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.impl.VoucherOrderCloseService;
import com.hmdp.service.impl.VoucherOrderStockCompensator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class VoucherOrderCloseTaskTest {

    private VoucherOrderMapper mapper;
    private VoucherOrderCloseService closeService;
    private VoucherOrderStockCompensator compensator;
    private VoucherOrderCloseTask task;

    @BeforeEach
    void setUp() {
        mapper = mock(VoucherOrderMapper.class);
        closeService = mock(VoucherOrderCloseService.class);
        compensator = mock(VoucherOrderStockCompensator.class);
        task = new VoucherOrderCloseTask();
        ReflectionTestUtils.setField(task, "voucherOrderMapper", mapper);
        ReflectionTestUtils.setField(task, "voucherOrderCloseService", closeService);
        ReflectionTestUtils.setField(task, "stockCompensator", compensator);
        ReflectionTestUtils.setField(task, "batchSize", 2);
        ReflectionTestUtils.setField(task, "maxBatchesPerRun", 3);
    }

    @Test
    void scansMultipleBatchesAndCompensatesOnlyClosedOrders() {
        LocalDateTime cutoff = LocalDateTime.of(2026, 8, 8, 12, 0);
        VoucherOrder first = order(1L, cutoff.minusMinutes(3));
        VoucherOrder second = order(2L, cutoff.minusMinutes(2));
        VoucherOrder third = order(3L, cutoff.minusMinutes(1));

        when(mapper.findExpiredUnpaidOrders(any(), any(), any(), anyInt()))
                .thenReturn(Arrays.asList(first, second), Collections.singletonList(third));
        when(closeService.closeExpiredOrder(first)).thenReturn(true);
        when(closeService.closeExpiredOrder(second)).thenReturn(false);
        when(closeService.closeExpiredOrder(third)).thenReturn(true);

        assertEquals(2, task.closeExpiredOrders(cutoff));

        verify(mapper, times(2)).findExpiredUnpaidOrders(any(), any(), any(), anyInt());
        verify(compensator).compensate(first);
        verify(compensator, never()).compensate(second);
        verify(compensator).compensate(third);
    }

    private static VoucherOrder order(Long id, LocalDateTime createTime) {
        return new VoucherOrder()
                .setId(id)
                .setVoucherId(100L + id)
                .setVersion(0)
                .setCreateTime(createTime);
    }
}
