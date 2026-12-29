package com.hmdp.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.dto.SeckillMessageDTO;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.TaskExecutor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class SeckillPublisher {

    private static final String TOPIC = "seckill_topic";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final TaskExecutor taskExecutor;

    public SeckillPublisher(KafkaTemplate<String, String> kafkaTemplate,
                            ObjectMapper objectMapper,
                            @Qualifier("applicationTaskExecutor") TaskExecutor taskExecutor) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.taskExecutor = taskExecutor;
    }

    public void send(SeckillMessageDTO message, Runnable onAcknowledged) {
        Long orderId = message.getOrderId();
        try {
            String payload = objectMapper.writeValueAsString(message);
            kafkaTemplate.send(TOPIC, String.valueOf(orderId), payload).addCallback(
                    result -> dispatchAcknowledgement(orderId, onAcknowledged),
                    error -> log.warn("Kafka发送秒杀消息失败，等待定时重试。orderId={}", orderId, error));
        } catch (JsonProcessingException | RuntimeException e) {
            log.warn("提交秒杀消息失败，等待定时重试。orderId={}", orderId, e);
        }
    }

    private void dispatchAcknowledgement(Long orderId, Runnable onAcknowledged) {
        try {
            taskExecutor.execute(() -> {
                try {
                    onAcknowledged.run();
                } catch (RuntimeException e) {
                    log.warn("处理秒杀消息发送确认失败，等待定时重试。orderId={}", orderId, e);
                }
            });
        } catch (RuntimeException e) {
            log.warn("提交秒杀消息确认任务失败，等待定时重试。orderId={}", orderId, e);
        }
    }
}
