package com.hmdp.service;

import com.hmdp.dto.SeckillMessageDTO;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.StockReturn;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.StockOutboxMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.impl.VoucherRedisService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** 只连接显式指定的本地临时 Redis（空的 15 号库），不加载开发环境。 */
@EnabledIfEnvironmentVariable(named = "SECKILL_TEST_REDIS_PORT", matches = "[0-9]+")
class SeckillOutboxRedisTest {
    private static final Long ID = 901234567890123457L;
    private static final String RECORD = "seckill:outbox:order:" + ID;
    private static final String DUE = "seckill:outbox:due";
    private static final String COUPON = "seckill:coupon:33";
    private static final String FLAG = "seckill:orders:33:22";
    private static LettuceConnectionFactory connection;
    private static StringRedisTemplate redis;

    private final VoucherOrderMapper orders = mock(VoucherOrderMapper.class);
    private final SeckillPublisher publisher = mock(SeckillPublisher.class);
    private final List<SeckillMessageDTO> sent = new ArrayList<>();
    private final List<Runnable> acks = new ArrayList<>();
    private final VoucherRedisService preload = new VoucherRedisService();
    private SeckillOutbox outbox;

    @BeforeAll
    static void connect() {
        int port = Integer.parseInt(System.getenv("SECKILL_TEST_REDIS_PORT"));
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", port);
        config.setDatabase(15);
        connection = new LettuceConnectionFactory(config);
        connection.afterPropertiesSet();
        redis = new StringRedisTemplate(connection);
        assertEquals(Long.valueOf(0), redis.execute((RedisCallback<Long>) c -> c.dbSize()), "需要空的 Redis 测试库");
    }

    @AfterAll
    static void disconnect() {
        connection.destroy();
    }

    @BeforeEach
    void prepare() {
        ISeckillVoucherService vouchers = mock(ISeckillVoucherService.class);
        when(vouchers.list()).thenReturn(Collections.singletonList(new SeckillVoucher().setVoucherId(33L)
                .setStock(1).setBeginTime(LocalDateTime.now().minusMinutes(5))
                .setEndTime(LocalDateTime.now().plusHours(1))));
        ReflectionTestUtils.setField(preload, "iSeckillVoucherService", vouchers);
        ReflectionTestUtils.setField(preload, "stringRedisTemplate", redis);
        preload.preloadAllVouchers();
        doAnswer(call -> {
            sent.add(call.getArgument(0));
            acks.add(call.getArgument(1));
            return null;
        }).when(publisher).send(any(), any());
        outbox = new SeckillOutbox(redis, orders, publisher, 30000, 360000, 10);
    }

    @AfterEach
    void cleanup() {
        redis.delete(Arrays.asList(COUPON, FLAG, RECORD, DUE, "seckill:rate:33"));
    }

    @Test
    void recoversAfterReservationAndIgnoresStaleAck() {
        reserve();
        assertEquals("PENDING", redis.opsForHash().get(RECORD, "status"));
        preload.preloadAllVouchers();
        assertReserved();
        assertEquals(4, outbox.reserveAndSend(ID + 1, 22L, 33L, 10, 100));
        assertEquals(1, sent.size());
        assertEquals(1L, redis.opsForZSet().size(DUE).longValue());

        // 模拟进程重启，未收到第一次发送的结果。只使用 Redis 中保存的内容恢复。
        SeckillOutbox restarted = new SeckillOutbox(redis, orders, publisher, 30000, 360000, 10);
        expire();
        restarted.retryDue();
        outbox.retryDue();
        assertEquals(2, sent.size());
        assertEquals(sent.get(0), sent.get(1));
        assertEquals(ID, sent.get(1).getOrderId());
        acks.get(0).run();
        assertEquals("PENDING", redis.opsForHash().get(RECORD, "status"));
        acks.get(1).run();
        assertEquals("SENT", redis.opsForHash().get(RECORD, "status"));
        assertReserved();
    }

    @Test
    void resendsSentOrderOnlyIfDatabaseStillHasNoOrder() {
        reserve();
        acks.get(0).run();
        assertEquals("SENT", redis.opsForHash().get(RECORD, "status"));
        outbox.retryDue();
        verifyNoInteractions(orders);
        expire();
        outbox.retryDue();
        assertEquals(2, sent.size());
        assertEquals(sent.get(0), sent.get(1));
        assertReserved();
    }

    @Test
    void committedOrderIsCleanedWithoutAnotherSendEvenIfAckComesLater() {
        reserve();
        when(orders.selectById(ID)).thenReturn(new VoucherOrder().setId(ID).setUserId(22L).setVoucherId(33L));
        expire();
        outbox.retryDue();
        acks.get(0).run();
        assertEquals(1, sent.size());
        assertCompleted();
    }

    @Test
    void consumerMayFinishBeforeProducerCallback() {
        reserve();
        outbox.complete(sent.get(0));
        acks.get(0).run();
        outbox.complete(sent.get(0));
        assertCompleted();
    }

    @Test
    void databaseFailureOrConflictingOrderDoesNotReleaseOrResend() {
        reserve();
        when(orders.selectById(ID)).thenThrow(new IllegalStateException("database down"))
                .thenReturn(new VoucherOrder().setId(ID).setUserId(44L).setVoucherId(33L));
        expire();
        outbox.retryDue();
        expire();
        outbox.retryDue();
        assertEquals(1, sent.size());
        assertTrue(redis.hasKey(RECORD));
        assertNotNull(redis.opsForZSet().score(DUE, ID.toString()));
        assertReserved();
    }

    @Test
    void invalidIndexDoesNotLeavePartialReservation() {
        redis.opsForValue().set(DUE, "invalid");
        assertEquals(-1, outbox.reserveAndSend(ID, 22L, 33L, 10, 100));
        assertEquals("1", redis.opsForHash().get(COUPON, "stock"));
        assertFalse(redis.hasKey(FLAG));
        assertFalse(redis.hasKey(RECORD));
        verifyNoInteractions(publisher);
    }

    @Test
    void redisReturnCanBeReplayedAfterLostCompletionAndDoesNotRoundOrderIds() {
        reserve();
        StockOutboxMapper tasks = mock(StockOutboxMapper.class);
        StockReturnJob job = returnJob(tasks, Instant.now().getEpochSecond() + 3600);
        doThrow(new IllegalStateException("完成状态未落库")).doReturn(1).when(tasks).complete(ID);
        job.returnDueStock();
        assertFalse(redis.hasKey(FLAG));
        assertEquals("1", redis.opsForHash().get(COUPON, "stock"));
        job.returnDueStock();
        assertEquals("1", redis.opsForHash().get(COUPON, "stock"));
        // 这两个大整数在 Lua 转为 double 后会相同。
        assertEquals(0, outbox.reserveAndSend(ID + 1, 22L, 33L, 10, 100));
        job.returnDueStock();
        assertEquals(String.valueOf(ID + 1), redis.opsForValue().get(FLAG));
        assertEquals("0", redis.opsForHash().get(COUPON, "stock"));
        verify(tasks, times(3)).complete(ID);
        redis.delete("seckill:outbox:order:" + (ID + 1));
    }

    @Test
    void returnAfterSaleIsNoOpAndMissingStockDoesNotCreateInventory() {
        reserve();
        StockOutboxMapper tasks = mock(StockOutboxMapper.class);
        returnJob(tasks, Instant.now().getEpochSecond() - 1).returnDueStock();
        assertReserved();
        verify(tasks).complete(ID);

        redis.opsForHash().delete(COUPON, "stock");
        returnJob(tasks, Instant.now().getEpochSecond() + 3600).returnDueStock();
        verify(tasks).recordFailure(ID);
        assertFalse(redis.opsForHash().hasKey(COUPON, "stock"));
        assertEquals(ID.toString(), redis.opsForValue().get(FLAG));
    }

    private StockReturnJob returnJob(StockOutboxMapper tasks, long endEpoch) {
        StockReturn item = new StockReturn();
        item.setOrderId(ID);
        item.setVoucherId(33L);
        item.setUserId(22L);
        item.setEndEpoch(endEpoch);
        when(tasks.findDue(10)).thenReturn(Collections.singletonList(item));
        when(tasks.claim(ID, 30)).thenReturn(1);
        return new StockReturnJob(tasks, redis, 10, 30);
    }

    private void reserve() {
        assertEquals(0, outbox.reserveAndSend(ID, 22L, 33L, 10, 100));
        assertEquals(1, sent.size());
        assertNotNull(redis.opsForZSet().score(DUE, ID.toString()));
    }

    private void expire() {
        redis.opsForZSet().add(DUE, ID.toString(), 0);
    }

    private void assertReserved() {
        assertEquals("0", redis.opsForHash().get(COUPON, "stock"));
        assertEquals(ID.toString(), redis.opsForValue().get(FLAG));
    }

    private void assertCompleted() {
        assertFalse(redis.hasKey(RECORD));
        assertNull(redis.opsForZSet().score(DUE, ID.toString()));
        assertReserved();
    }
}
