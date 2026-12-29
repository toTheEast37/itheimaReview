package com.hmdp.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.dto.SeckillMessageDTO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.task.TaskExecutor;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.util.concurrent.SettableListenableFuture;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SeckillPublisherTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Mock
    private TaskExecutor taskExecutor;

    @Mock
    private Runnable onAcknowledged;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final SettableListenableFuture<SendResult<String, String>> future = new SettableListenableFuture<>();
    private SeckillMessageDTO message;
    private SeckillPublisher publisher;

    @BeforeEach
    void setUp() {
        message = new SeckillMessageDTO();
        message.setOrderId(42L);
        message.setUserId(7L);
        message.setGoodsId(3L);
        publisher = new SeckillPublisher(kafkaTemplate, objectMapper, taskExecutor);
    }

    @Test
    void sendsOriginalPayloadWithOrderIdKeyAndDispatchesAcknowledgementAfterSuccess() throws Exception {
        stubSend();

        publisher.send(message, onAcknowledged);

        verifyNoInteractions(taskExecutor, onAcknowledged);

        future.set(null);

        ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
        verify(taskExecutor).execute(callback.capture());
        verifyNoInteractions(onAcknowledged);

        callback.getValue().run();

        verify(onAcknowledged).run();
        verifySentOnce();
    }

    @Test
    void leavesMessagePendingOnAsynchronousSendFailure() throws Exception {
        stubSend();

        publisher.send(message, onAcknowledged);
        future.setException(new IllegalStateException("Kafka send failed"));

        verifyNoInteractions(taskExecutor, onAcknowledged);
        verifySentOnce();
    }

    @Test
    void leavesMessagePendingOnSynchronousSendFailure() throws Exception {
        when(kafkaTemplate.send("seckill_topic", "42", objectMapper.writeValueAsString(message)))
                .thenThrow(new IllegalStateException("Producer unavailable"));

        assertDoesNotThrow(() -> publisher.send(message, onAcknowledged));

        verifyNoInteractions(taskExecutor, onAcknowledged);
        verifySentOnce();
    }

    @Test
    void leavesMessagePendingOnSerializationFailure() throws Exception {
        ObjectMapper failingMapper = mock(ObjectMapper.class);
        when(failingMapper.writeValueAsString(message))
                .thenThrow(new JsonProcessingException("serialization failed") { });
        SeckillPublisher publisherWithFailingMapper = new SeckillPublisher(kafkaTemplate, failingMapper, taskExecutor);

        assertDoesNotThrow(() -> publisherWithFailingMapper.send(message, onAcknowledged));

        verifyNoInteractions(kafkaTemplate, taskExecutor, onAcknowledged);
    }

    @Test
    void leavesMessagePendingIfAcknowledgementTaskIsRejected() throws Exception {
        stubSend();
        doThrow(new TaskRejectedException("Executor unavailable")).when(taskExecutor).execute(any(Runnable.class));

        publisher.send(message, onAcknowledged);
        future.set(null);

        verify(taskExecutor).execute(any(Runnable.class));
        verifyNoInteractions(onAcknowledged);
        verifySentOnce();
    }

    @Test
    void leavesMessagePendingIfAcknowledgementCallbackFails() throws Exception {
        stubSend();
        doThrow(new IllegalStateException("Outbox unavailable")).when(onAcknowledged).run();

        publisher.send(message, onAcknowledged);
        future.set(null);

        ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
        verify(taskExecutor).execute(callback.capture());

        assertDoesNotThrow(() -> callback.getValue().run());
        verify(onAcknowledged).run();
        verifySentOnce();
    }

    private void stubSend() throws JsonProcessingException {
        when(kafkaTemplate.send("seckill_topic", "42", objectMapper.writeValueAsString(message)))
                .thenReturn(future);
    }

    private void verifySentOnce() throws JsonProcessingException {
        verify(kafkaTemplate).send("seckill_topic", "42", objectMapper.writeValueAsString(message));
        verifyNoMoreInteractions(kafkaTemplate);
    }
}
