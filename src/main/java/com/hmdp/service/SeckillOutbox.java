package com.hmdp.service;

import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.util.Assert;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import static com.hmdp.utils.RedisConstants.SECKILL_COUPON_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_ORDER_KEY;

/** 预扣成功即记录待发订单。Kafka ACK 只延后核对，MySQL 建单才结束重试。 */
@Slf4j
@Service
public class SeckillOutbox {
    private static final String RECORD = "seckill:outbox:order:";
    private static final String DUE = "seckill:outbox:due";
    private static final DefaultRedisScript<Long> RESERVE = script("seckill", Long.class);
    private static final DefaultRedisScript<List> DUE_IDS = script("outbox_due", List.class);
    private static final DefaultRedisScript<List> CLAIM = script("outbox_claim", List.class);
    private static final DefaultRedisScript<Long> ACK = script("outbox_ack", Long.class);
    private static final DefaultRedisScript<Long> COMPLETE = script("outbox_complete", Long.class);

    private final StringRedisTemplate redis;
    private final VoucherOrderMapper orders;
    private final SeckillPublisher publisher;
    private final long retryAfterMs;
    private final long confirmAfterMs;
    private final int batchSize;

    public SeckillOutbox(StringRedisTemplate redis, VoucherOrderMapper orders, SeckillPublisher publisher,
                         @Value("${seckill.outbox.retry-after-ms:30000}") long retryAfterMs,
                         @Value("${seckill.outbox.confirm-after-ms:360000}") long confirmAfterMs,
                         @Value("${seckill.outbox.batch-size:50}") int batchSize) {
        Assert.isTrue(retryAfterMs > 0 && confirmAfterMs > 0 && batchSize > 0, "秒杀补发间隔和批量大小必须为正数");
        this.redis = redis;
        this.orders = orders;
        this.publisher = publisher;
        this.retryAfterMs = retryAfterMs;
        this.confirmAfterMs = confirmAfterMs;
        this.batchSize = batchSize;
    }

    public int reserveAndSend(Long orderId, Long userId, Long voucherId, long windowSeconds, long maxRequests) {
        List<String> keys = Arrays.asList(SECKILL_COUPON_KEY + voucherId,
                SECKILL_ORDER_KEY + voucherId + ":" + userId, "seckill:rate:" + voucherId, RECORD + orderId, DUE);
        Long result = redis.execute(RESERVE, keys, String.valueOf(windowSeconds), String.valueOf(maxRequests),
                orderId.toString(), userId.toString(), voucherId.toString(), String.valueOf(retryAfterMs));
        int code = Objects.requireNonNull(result, "秒杀预扣结果为空").intValue();
        if (code == 0) {
            send(message(orderId, userId, voucherId), "1");
        }
        return code;
    }

    private void send(SeckillMessageDTO message, String attempt) {
        String id = message.getOrderId().toString();
        publisher.send(message, () -> redis.execute(ACK, Arrays.asList(RECORD + id, DUE),
                id, attempt, String.valueOf(confirmAfterMs)));
    }

    @Scheduled(fixedDelayString = "${seckill.outbox.scan-interval-ms:5000}")
    public void retryDue() {
        List<?> ids = redis.execute(DUE_IDS, Collections.singletonList(DUE), String.valueOf(batchSize));
        if (ids == null) {
            return;
        }
        for (Object id : ids) {
            try {
                recover(id.toString());
            } catch (RuntimeException e) {
                log.error("核对秒杀订单失败，保留记录等待下次核对。orderId={}", id, e);
            }
        }
    }

    private void recover(String id) {
        List<?> item = redis.execute(CLAIM, Arrays.asList(RECORD + id, DUE), id, String.valueOf(retryAfterMs));
        if (item == null || item.isEmpty()) {
            return; // 已建单、被其他实例认领，或刚收到 ACK
        }
        SeckillMessageDTO message = message(Long.valueOf(id), Long.valueOf(item.get(0).toString()),
                Long.valueOf(item.get(1).toString()));
        // 可能在事务提交后、清理 Redis 前宕机。必须核对数据库，不能只靠发送状态判断。
        VoucherOrder order = orders.selectById(message.getOrderId());
        if (order == null) {
            send(message, item.get(2).toString());
        } else if (message.matches(order)) {
            complete(message);
        } else {
            log.error("秒杀订单与待发记录不符，保留记录待排查。orderId={}", id);
        }
    }

    public void complete(SeckillMessageDTO message) {
        String id = message.getOrderId().toString();
        redis.execute(COMPLETE, Arrays.asList(RECORD + id, DUE), id,
                message.getUserId().toString(), message.getGoodsId().toString());
    }

    private static SeckillMessageDTO message(Long orderId, Long userId, Long voucherId) {
        SeckillMessageDTO message = new SeckillMessageDTO();
        message.setOrderId(orderId);
        message.setUserId(userId);
        message.setGoodsId(voucherId);
        return message;
    }

    private static <T> DefaultRedisScript<T> script(String name, Class<T> type) {
        DefaultRedisScript<T> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("lua/" + name + ".lua"));
        script.setResultType(type);
        return script;
    }
}
