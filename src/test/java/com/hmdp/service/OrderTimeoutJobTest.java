package com.hmdp.service;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;

import static org.mockito.Mockito.*;

class OrderTimeoutJobTest {
    private final VoucherOrderMapper mapper = mock(VoucherOrderMapper.class);
    private final IVoucherOrderService orders = mock(IVoucherOrderService.class);
    private final OrderTimeoutJob job = new OrderTimeoutJob(mapper, orders, 2);

    @Test
    void advancesPastFailuresAndRestartsWithNewCutoff() {
        LocalDateTime now = LocalDateTime.of(2026, 1, 1, 12, 0);
        LocalDateTime next = now.plusSeconds(10);
        VoucherOrder first = new VoucherOrder().setId(101L).setExpireTime(now.minusSeconds(1));
        VoucherOrder second = new VoucherOrder().setId(105L).setExpireTime(first.getExpireTime());
        VoucherOrder third = new VoucherOrder().setId(102L).setExpireTime(now);
        when(mapper.currentTime()).thenReturn(now, next);
        when(mapper.findExpired(now, null, 2)).thenReturn(Arrays.asList(first, second));
        when(mapper.findExpired(now, second, 2)).thenReturn(Collections.singletonList(third));
        when(mapper.findExpired(next, null, 2)).thenReturn(Collections.singletonList(second));
        when(orders.closeExpiredOrder(101L)).thenReturn(false); // 已被其他实例关闭
        when(orders.closeExpiredOrder(105L)).thenThrow(new IllegalStateException("事务回滚")).thenReturn(true);

        job.closeExpiredOrders();
        verify(orders).closeExpiredOrder(101L);
        verify(orders).closeExpiredOrder(105L);
        verify(orders).closeExpiredOrder(102L);
        job.closeExpiredOrders();
        verify(orders, times(2)).closeExpiredOrder(105L);
        verify(mapper, times(2)).currentTime();
    }
}
