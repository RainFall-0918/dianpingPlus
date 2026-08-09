package com.hmdp.service.impl;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class VoucherOrderCloseServiceTest {

    private VoucherOrderMapper voucherOrderMapper;
    private SeckillVoucherMapper seckillVoucherMapper;
    private VoucherOrderCloseService service;
    private VoucherOrder candidate;

    @BeforeEach
    void setUp() {
        voucherOrderMapper = mock(VoucherOrderMapper.class);
        seckillVoucherMapper = mock(SeckillVoucherMapper.class);
        service = new VoucherOrderCloseService();
        ReflectionTestUtils.setField(service, "voucherOrderMapper", voucherOrderMapper);
        ReflectionTestUtils.setField(service, "seckillVoucherMapper", seckillVoucherMapper);
        candidate = new VoucherOrder()
                .setId(101L)
                .setVoucherId(201L)
                .setVersion(0);
    }

    @Test
    void doesNotRestoreStockWhenOrderTransitionLoses() {
        when(voucherOrderMapper.markCanceled(101L, 0)).thenReturn(0);

        assertFalse(service.closeExpiredOrder(candidate));

        verify(seckillVoucherMapper, never()).restoreStock(201L);
    }

    @Test
    void repeatedCloseRestoresStockOnlyOnce() {
        when(voucherOrderMapper.markCanceled(101L, 0)).thenReturn(1, 0);
        when(seckillVoucherMapper.restoreStock(201L)).thenReturn(1);

        assertTrue(service.closeExpiredOrder(candidate));
        assertFalse(service.closeExpiredOrder(candidate));

        verify(seckillVoucherMapper, times(1)).restoreStock(201L);
    }
}
