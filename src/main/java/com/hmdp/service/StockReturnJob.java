package com.hmdp.service;

import com.hmdp.entity.StockReturn;
import com.hmdp.mapper.StockOutboxMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import java.util.Arrays;
import java.util.Objects;

import static com.hmdp.utils.RedisConstants.SECKILL_COUPON_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_ORDER_KEY;

@Slf4j
@Component
public class StockReturnJob {
    private final StockOutboxMapper outbox;
    private final StringRedisTemplate redis;
    private final int batchSize;
    private final int retrySeconds;
    private final DefaultRedisScript<Long> script = new DefaultRedisScript<>();

    public StockReturnJob(StockOutboxMapper outbox, StringRedisTemplate redis,
                          @Value("${seckill.stock-return.batch-size:100}") int batchSize,
                          @Value("${seckill.stock-return.retry-seconds:30}") int retrySeconds) {
        Assert.isTrue(batchSize > 0 && retrySeconds > 0, "归还库存批量大小和重试间隔必须为正数");
        this.outbox = outbox;
        this.redis = redis;
        this.batchSize = batchSize;
        this.retrySeconds = retrySeconds;
        script.setLocation(new ClassPathResource("lua/return_stock.lua"));
        script.setResultType(Long.class);
    }

    @Scheduled(fixedDelayString = "${seckill.stock-return.scan-interval-ms:1000}")
    public void returnDueStock() {
        for (StockReturn item : outbox.findDue(batchSize)) {
            Long id = item.getOrderId();
            if (outbox.claim(id, retrySeconds) == 0) {
                continue;
            }
            try {
                String flag = SECKILL_ORDER_KEY + item.getVoucherId() + ":" + item.getUserId();
                Long result = redis.execute(script, Arrays.asList(SECKILL_COUPON_KEY + item.getVoucherId(), flag),
                        id.toString(), item.getEndEpoch().toString());
                // Lua 返回 0 时已经没有这笔订单的资格需要释放，重试也可以安全结束。
                Objects.requireNonNull(result, "Redis 归还库存结果为空");
                outbox.complete(id);
            } catch (RuntimeException ex) {
                log.warn("归还秒杀库存失败，保留记录等待重试。orderId={}", id, ex);
                outbox.recordFailure(id);
            }
        }
    }
}
