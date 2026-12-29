package com.hmdp.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.SeckillOutbox;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InOrder;
import org.springframework.dao.DuplicateKeyException;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class SeckillConsumerTest {

    private static final String MESSAGE = "{\"orderId\":11,\"userId\":22,\"goodsId\":33}";

    private final IVoucherOrderService voucherOrderService = mock(IVoucherOrderService.class);
    private final SeckillOutbox outbox = mock(SeckillOutbox.class);
    private final SeckillConsumer consumer = new SeckillConsumer(new ObjectMapper(), voucherOrderService, outbox);

    @Test
    void completesOutboxAfterOrderCreationReturns() {
        consumer.listen(MESSAGE);

        InOrder calls = inOrder(voucherOrderService, outbox);
        calls.verify(voucherOrderService).createVoucherOrder(11L, 22L, 33L);
        calls.verify(outbox).complete(expectedMessage());
    }

    @Test
    void completesOutboxWhenDuplicateMatchesAnExistingOrder() {
        duplicateOrder();
        when(voucherOrderService.getById(11L)).thenReturn(new VoucherOrder()
                .setId(11L).setUserId(22L).setVoucherId(33L));

        consumer.listen(MESSAGE);

        InOrder calls = inOrder(voucherOrderService, outbox);
        calls.verify(voucherOrderService).createVoucherOrder(11L, 22L, 33L);
        calls.verify(voucherOrderService).getById(11L);
        calls.verify(outbox).complete(expectedMessage());
    }

    @ParameterizedTest
    @CsvSource({"12,22,33", "11,23,33", "11,22,34"})
    void propagatesDuplicateWhenExistingOrderDoesNotMatch(long orderId, long userId, long voucherId) {
        DuplicateKeyException duplicate = duplicateOrder();
        when(voucherOrderService.getById(11L)).thenReturn(new VoucherOrder()
                .setId(orderId).setUserId(userId).setVoucherId(voucherId));

        assertSame(duplicate, assertThrows(DuplicateKeyException.class, () -> consumer.listen(MESSAGE)));
        verifyNoInteractions(outbox);
    }

    @Test
    void propagatesDuplicateWhenOrderIdIsMissingInDatabase() {
        DuplicateKeyException duplicate = duplicateOrder();

        assertSame(duplicate, assertThrows(DuplicateKeyException.class, () -> consumer.listen(MESSAGE)));
        verifyNoInteractions(outbox);
    }

    @Test
    void leavesOutboxPendingWhenOrderCreationFails() {
        IllegalStateException failure = new IllegalStateException("库存不足");
        doThrow(failure).when(voucherOrderService).createVoucherOrder(11L, 22L, 33L);

        assertSame(failure, assertThrows(IllegalStateException.class, () -> consumer.listen(MESSAGE)));
        verifyNoInteractions(outbox);
    }

    @Test
    void returnsNormallyWhenOutboxCleanupFails() {
        doThrow(new IllegalStateException("Redis unavailable")).when(outbox).complete(expectedMessage());

        consumer.listen(MESSAGE);

        verify(voucherOrderService).createVoucherOrder(11L, 22L, 33L);
        verify(outbox).complete(expectedMessage());
    }

    @Test
    void ignoresMalformedJson() {
        consumer.listen("{");

        verifyNoInteractions(voucherOrderService, outbox);
    }

    private DuplicateKeyException duplicateOrder() {
        DuplicateKeyException duplicate = new DuplicateKeyException("duplicate order");
        doThrow(duplicate).when(voucherOrderService).createVoucherOrder(11L, 22L, 33L);
        return duplicate;
    }

    private SeckillMessageDTO expectedMessage() {
        SeckillMessageDTO message = new SeckillMessageDTO();
        message.setOrderId(11L);
        message.setUserId(22L);
        message.setGoodsId(33L);
        return message;
    }
}
