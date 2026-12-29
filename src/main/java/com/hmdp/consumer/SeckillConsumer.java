package com.hmdp.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.SeckillOutbox;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class SeckillConsumer {

    private final ObjectMapper objectMapper;
    private final IVoucherOrderService voucherOrderService;
    private final SeckillOutbox outbox;

    @KafkaListener(topics = "seckill_topic")
    public void listen(String msg) {
        SeckillMessageDTO message;
        try {
            message = objectMapper.readValue(msg, SeckillMessageDTO.class);
        } catch (JsonProcessingException e) {
            log.error("秒杀消息JSON解析失败，已丢弃脏消息：{}", msg, e);
            return;
        }

        try {
            createOrConfirmOrder(message);
        } catch (RuntimeException e) {
            log.error("秒杀订单处理失败，准备触发 Kafka 重试。msg={}", msg, e);
            throw e;
        }

        try {
            // 建单事务已提交，Redis 清理失败时由定时核对重试。
            outbox.complete(message);
        } catch (RuntimeException e) {
            log.warn("秒杀订单已提交，待发记录清理失败，等待定时核对。orderId={}", message.getOrderId(), e);
        }
    }

    private void createOrConfirmOrder(SeckillMessageDTO message) {
        Long orderId = message.getOrderId();
        Long userId = message.getUserId();
        Long voucherId = message.getGoodsId();
        try {
            voucherOrderService.createVoucherOrder(orderId, userId, voucherId);
        } catch (DuplicateKeyException e) {
            // 唯一键冲突也可能来自其他订单，核对订单信息再确认消费完成。
            VoucherOrder existingOrder = voucherOrderService.getById(orderId);
            if (!message.matches(existingOrder)) {
                throw e;
            }
        }
    }
}
