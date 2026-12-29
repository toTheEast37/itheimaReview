package com.hmdp.service;

import com.hmdp.HmDianPingApplication;
import com.hmdp.config.LoginInterceptor;
import com.hmdp.config.RefreshTokenInterceptor;
import com.hmdp.controller.VoucherOrderController;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.UserHolder;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** 只在工作流的临时服务上运行。使用真实的 Spring 定时任务、Kafka 消费组和 MySQL 事务。 */
@EnabledIfEnvironmentVariable(named = "SECKILL_KAFKA_CONTAINER", matches = "[a-f0-9]{12,64}")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class SeckillRecoveryIT {
    private static final long CRASH_ORDER = 901234567890123457L;
    private static final long USER = 22L;
    private static final String DUE = "seckill:outbox:due";
    private static final String RECORD = "seckill:outbox:order:";
    private ConfigurableApplicationContext app;
    private StringRedisTemplate redis;
    private JdbcTemplate db;
    private IVoucherOrderService orders;

    /** 子 JVM 在 Lua 成功后、首次提交 Kafka 前退出，主 JVM 无法使用它的内存或回调。 */
    public static class CrashingProducer {
        public static void main(String[] args) {
            LettuceConnectionFactory connection = new LettuceConnectionFactory("127.0.0.1", 6379);
            connection.afterPropertiesSet();
            StringRedisTemplate redis = new StringRedisTemplate(connection);
            long now = Instant.now().getEpochSecond();
            redis.opsForHash().put("seckill:coupon:101", "start", String.valueOf(now - 60));
            redis.opsForHash().put("seckill:coupon:101", "end", String.valueOf(now + 3600));
            redis.opsForHash().put("seckill:coupon:101", "stock", "2");
            SeckillPublisher publisher = mock(SeckillPublisher.class);
            doAnswer(invocation -> {
                assertEquals("PENDING", redis.opsForHash().get(RECORD + CRASH_ORDER, "status"));
                assertNotNull(redis.opsForZSet().score(DUE, String.valueOf(CRASH_ORDER)));
                Runtime.getRuntime().halt(42);
                return null;
            }).when(publisher).send(any(), any());
            new SeckillOutbox(redis, null, publisher, 1000, 3000, 10)
                    .reserveAndSend(CRASH_ORDER, USER, 101L, 10, 100);
            fail("未到达发送前的故障注入点");
        }
    }

    @BeforeAll
    void restartAfterPreDebit() throws Exception {
        Files.createDirectories(Paths.get("target/surefire-reports"));
        String java = new File(System.getProperty("java.home"), "bin/java").getPath();
        Process child = new ProcessBuilder(java, "-cp", System.getProperty("surefire.test.class.path"),
                CrashingProducer.class.getName()).redirectErrorStream(true)
                .redirectOutput(new File("target/surefire-reports/seckill-child.log")).start();
        try {
            assertTrue(child.waitFor(40, SECONDS), "预扣子进程未按时退出");
            assertEquals(42, child.exitValue(), "子进程没有在 Kafka 发送前退出");
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
        app = new SpringApplicationBuilder(HmDianPingApplication.class).web(WebApplicationType.NONE).run(
                "--spring.profiles.active=seckill-it",
                "--spring.datasource.url=jdbc:mysql://127.0.0.1:3307/seckill_it?useSSL=false&serverTimezone=UTC&allowPublicKeyRetrieval=true",
                "--spring.kafka.consumer.group-id=seckill-it",
                "--spring.kafka.producer.properties.max.block.ms=2000",
                "--spring.kafka.producer.properties.request.timeout.ms=1500",
                "--spring.kafka.producer.properties.delivery.timeout.ms=3000",
                "--seckill.outbox.scan-interval-ms=250",
                "--seckill.outbox.retry-after-ms=4000",
                "--seckill.outbox.confirm-after-ms=5000",
                "--seckill.order.scan-interval-ms=250",
                "--seckill.order.batch-size=2",
                "--seckill.stock-return.scan-interval-ms=250",
                "--seckill.stock-return.retry-seconds=1");
        redis = app.getBean(StringRedisTemplate.class);
        db = app.getBean(JdbcTemplate.class);
        orders = app.getBean(IVoucherOrderService.class);
    }

    @AfterAll
    void close() {
        if (app != null) app.close();
    }

    @Test
    @Order(1)
    void restartRecoversOriginalIdAndKeepsReservedStock() throws Exception {
        assertCompleted(CRASH_ORDER, 101);
    }

    @Test
    @Order(2)
    void brokerOutageKeepsReservationUntilRecovery() throws Exception {
        long id;
        broker("pause");
        try {
            id = reserve(102);
            await("没有重新认领未确认订单", () -> attempts(id) >= 2);
            assertEquals("PENDING", redis.opsForHash().get(RECORD + id, "status"));
            assertEquals(0, count(102));
            assertEquals(2, stock(102));
            assertReserved(id, 102);
        } finally {
            broker("unpause");
        }
        assertCompleted(id, 102);
    }

    @Test
    @Order(3)
    void sentWithoutConsumerIsRetriedAndDuplicatesAreConsumedOnce() throws Exception {
        KafkaListenerEndpointRegistry listeners = app.getBean(KafkaListenerEndpointRegistry.class);
        listeners.stop();
        long id;
        TopicPartition partition = new TopicPartition("seckill_topic", 0);
        long duplicateOffset;
        try {
            id = reserve(103);
            await("未收到 Kafka ACK", () -> "SENT".equals(redis.opsForHash().get(RECORD + id, "status")));
            await("SENT 超时后未重新认领", () -> attempts(id) >= 2);
            assertEquals(0, count(103));
            assertReserved(id, 103);
            duplicateOffset = awaitDuplicate(partition, id);
        } finally {
            listeners.start();
        }
        // 等消费组提交越过重复消息的位点，避免第一条消息刚建单时就提前通过。
        try (AdminClient admin = AdminClient.create(Collections.singletonMap("bootstrap.servers", "127.0.0.1:9092"))) {
            await("消费组未处理到重复投递的消息", () -> {
                OffsetAndMetadata committed = admin.listConsumerGroupOffsets("seckill-it")
                        .partitionsToOffsetAndMetadata().get(10, SECONDS).get(partition);
                return committed != null && committed.offset() > duplicateOffset;
            });
        }
        assertCompleted(id, 103);
    }

    @Test
    @Order(4)
    void onlyOwnerCanQueryAndPayEvenAfterSaleEnds() throws Exception {
        long id = createOrder(104);
        assertFalse(asUser(USER + 1, () -> orders.queryOrder(id)).getSuccess());
        assertFalse(asUser(USER + 1, () -> orders.payOrder(id)).getSuccess());
        assertFalse(asUser(USER + 1, () -> orders.cancelOrder(id)).getSuccess());
        Result result = asUser(USER, () -> orders.queryOrder(id));
        assertTrue(result.getSuccess());
        VoucherOrder order = (VoucherOrder) result.getData();
        assertEquals(id, order.getId().longValue());
        assertEquals(1, order.getStatus().intValue());
        assertEquals(order.getCreateTime().plusMinutes(15), order.getExpireTime());
        assertFalse(orders.closeExpiredOrder(id));

        endSale(104);
        assertTrue(asUser(USER, () -> orders.payOrder(id)).getSuccess());
        assertTrue(asUser(USER, () -> orders.payOrder(id)).getSuccess());
        assertFalse(asUser(USER, () -> orders.cancelOrder(id)).getSuccess());
        assertPaid(id, 104);
    }

    @Test
    @Order(5)
    void concurrentPaymentAndCancellationHaveOneWinner() throws Exception {
        long id = createOrder(105);
        CyclicBarrier start = new CyclicBarrier(2);
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            Future<Result> payment = workers.submit(() -> {
                start.await(10, SECONDS);
                return asUser(USER, () -> orders.payOrder(id));
            });
            Future<Result> cancellation = workers.submit(() -> {
                start.await(10, SECONDS);
                return asUser(USER, () -> orders.cancelOrder(id));
            });
            boolean paid = payment.get(15, SECONDS).getSuccess();
            boolean cancelled = cancellation.get(15, SECONDS).getSuccess();
            assertNotEquals(paid, cancelled);
            if (paid) {
                assertPaid(id, 105);
            } else {
                assertReturned(id, 105);
            }
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    @Order(6)
    void expiredPaymentRejectedBeforeScannerClosesAndReplayPreservesNewOrder() throws Exception {
        long id = createOrder(106);
        // 截止时间的变更提交前对扫描线程不可见，确保拒付是因为过期，而非已经关单。
        new TransactionTemplate(app.getBean(PlatformTransactionManager.class)).executeWithoutResult(tx -> {
            db.update("UPDATE tb_voucher_order SET expire_time=NOW() - INTERVAL 1 SECOND WHERE id=?", id);
            assertFalse(asUser(USER, () -> orders.payOrder(id)).getSuccess());
            assertEquals(1, orders.getById(id).getStatus().intValue());
        });
        assertReturned(id, 106);
        assertFalse(orders.closeExpiredOrder(id));
        assertFalse(asUser(USER, () -> orders.payOrder(id)).getSuccess());
        long newId = reserve(106);
        await("未完成重新抢购", () -> count(106) == 2 && !redis.hasKey(RECORD + newId));
        // 模拟 Redis 已执行、MySQL 尚未确认的旧归还任务再次到期。
        assertEquals(1, db.update("UPDATE tb_stock_outbox SET status=0, next_retry_time=NOW() WHERE order_id=?", id));
        await("旧归还任务未被重新处理", () -> returned(id));
        assertEquals(1, stock(106));
        assertReserved(newId, 106);
    }

    @Test
    @Order(7)
    void cancelledOrderRetriesFailedRedisReturnWithoutRefundingMySqlTwice() throws Exception {
        long id = createOrder(107);
        redis.opsForHash().put("seckill:coupon:107", "stock", "invalid");
        try {
            assertTrue(asUser(USER, () -> orders.cancelOrder(id)).getSuccess());
            assertTrue(asUser(USER, () -> orders.cancelOrder(id)).getSuccess());
            await("Redis 失败后未保留重试记录", () -> db.queryForObject(
                    "SELECT COUNT(*) FROM tb_stock_outbox WHERE order_id=? AND status=0 AND retry_count>0",
                    Integer.class, id) == 1);
            assertEquals(2, stock(107));
            assertEquals(String.valueOf(id), redis.opsForValue().get("seckill:orders:107:" + USER));
        } finally {
            redis.opsForHash().put("seckill:coupon:107", "stock", "1");
        }
        assertReturned(id, 107);
    }

    @Test
    @Order(8)
    void outboxInsertFailureRollsBackCancellationAndRestock() throws Exception {
        long id = createOrder(108);
        blockReturn(id);
        try {
            assertThrows(DuplicateKeyException.class, () -> asUser(USER, () -> orders.cancelOrder(id)));
            assertEquals(1, orders.getById(id).getStatus().intValue());
            assertEquals(1, stock(108));
            assertReserved(id, 108);
        } finally {
            db.update("DELETE FROM tb_stock_outbox WHERE order_id=?", id);
        }
    }

    @Test
    @Order(9)
    void timeoutAfterSaleEndsOnlyRestocksMySql() throws Exception {
        long id = createOrder(109);
        endSale(109);
        db.update("UPDATE tb_voucher_order SET expire_time=NOW() - INTERVAL 1 SECOND WHERE id=?", id);
        await("活动结束后未超时关单", () -> orders.getById(id).getStatus() == 4);
        assertEquals(2, stock(109));
        assertNoReturnTask(id);
        assertEquals("1", redis.opsForHash().get("seckill:coupon:109", "stock"));
    }

    @Test
    @Order(10)
    void sameDeadlineScanSkipsFailedFirstPageAndRetriesItNextRound() throws Exception {
        long first = createOrder(110);
        long second = createOrder(111);
        long third = createOrder(112);
        assertTrue(first < second && second < third);
        // 每批两单，故意让第一页的归还记录全部冲突，三单在同一条 SQL 中同时到期。
        blockReturn(first);
        blockReturn(second);
        try {
            db.update("UPDATE tb_voucher_order SET expire_time=NOW() - INTERVAL 1 SECOND WHERE id IN (?,?,?)",
                    first, second, third);
            assertReturned(third, 112);
            assertEquals(1, orders.getById(first).getStatus().intValue());
            assertEquals(1, orders.getById(second).getStatus().intValue());
        } finally {
            db.update("DELETE FROM tb_stock_outbox WHERE order_id IN (?,?)", first, second);
        }
        assertReturned(first, 110);
        assertReturned(second, 111);
    }

    @Test
    @Order(11)
    void authenticatedHttpFlowPreservesTheOrderNumber() throws Exception {
        MockMvc mvc = MockMvcBuilders.standaloneSetup(app.getBean(VoucherOrderController.class))
                .addInterceptors(new RefreshTokenInterceptor(redis), new LoginInterceptor()).build();
        String token = "order-http-it";
        String session = RedisConstants.LOGIN_USER_KEY + token;
        redis.opsForHash().put(session, "id", String.valueOf(USER));
        try {
            mvc.perform(post("/voucher-order/seckill/113")).andExpect(status().isUnauthorized());
            String response = mvc.perform(post("/voucher-order/seckill/113").header("authorization", token))
                    .andExpect(jsonPath("$.success").value(true)).andExpect(jsonPath("$.data").isString())
                    .andReturn().getResponse().getContentAsString();
            String id = app.getBean(com.fasterxml.jackson.databind.ObjectMapper.class)
                    .readTree(response).get("data").asText();
            assertCompleted(Long.parseLong(id), 113);
            mvc.perform(get("/voucher-order/{id}", id).header("authorization", token))
                    .andExpect(jsonPath("$.data.id").value(id)).andExpect(jsonPath("$.data.status").value(1));
            mvc.perform(post("/voucher-order/{id}/pay", id).header("authorization", token))
                    .andExpect(jsonPath("$.success").value(true));
            mvc.perform(post("/voucher-order/{id}/cancel", id).header("authorization", token))
                    .andExpect(jsonPath("$.success").value(false));
            assertPaid(Long.parseLong(id), 113);
        } finally {
            redis.delete(session);
        }
    }

    @Test
    @Order(12)
    void competingTimeoutWorkersReturnStockOnlyOnce() throws Exception {
        long id = createOrder(114);
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        Callable<Boolean> close = () -> {
            ready.countDown();
            assertTrue(start.await(10, SECONDS));
            return orders.closeExpiredOrder(id);
        };
        try {
            Future<Boolean> first = workers.submit(close);
            Future<Boolean> second = workers.submit(close);
            assertTrue(ready.await(10, SECONDS));
            // 持有订单行锁时放行两个线程，提交后由各自的 MySQL 事务竞争关单。
            new TransactionTemplate(app.getBean(PlatformTransactionManager.class)).executeWithoutResult(tx -> {
                db.update("UPDATE tb_voucher_order SET expire_time=NOW() WHERE id=?", id);
                start.countDown();
            });
            boolean closedByFirst = first.get(15, SECONDS);
            boolean closedBySecond = second.get(15, SECONDS);
            // Spring 定时任务也在运行，允许第三个竞争者先关单。
            assertFalse(closedByFirst && closedBySecond);
            assertEquals(4, orders.getById(id).getStatus().intValue());
            assertReturned(id, 114);
            assertFalse(orders.closeExpiredOrder(id));
        } finally {
            workers.shutdownNow();
        }
    }

    private void blockReturn(long id) {
        db.update("INSERT INTO tb_stock_outbox (order_id,user_id,voucher_id,end_time,status,retry_count,next_retry_time) " +
                "SELECT id,user_id,voucher_id,NOW() + INTERVAL 1 HOUR,0,0,NOW() + INTERVAL 1 HOUR " +
                "FROM tb_voucher_order WHERE id=?", id);
    }

    private long createOrder(int voucherId) throws Exception {
        long id = reserve(voucherId);
        assertCompleted(id, voucherId);
        return id;
    }

    private void endSale(int voucherId) {
        db.update("UPDATE tb_seckill_voucher SET end_time=NOW() - INTERVAL 1 SECOND WHERE voucher_id=?", voucherId);
        Long end = db.queryForObject("SELECT UNIX_TIMESTAMP(end_time) FROM tb_seckill_voucher WHERE voucher_id=?",
                Long.class, voucherId);
        redis.opsForHash().put("seckill:coupon:" + voucherId, "end", String.valueOf(end));
    }

    private void assertPaid(long id, int voucherId) {
        VoucherOrder order = orders.getById(id);
        assertEquals(2, order.getStatus().intValue());
        assertNotNull(order.getPayTime());
        assertFalse(order.getPayTime().isBefore(order.getCreateTime()));
        assertTrue(order.getPayTime().isBefore(order.getExpireTime()));
        assertNoReturnTask(id);
        assertEquals(1, stock(voucherId));
        assertReserved(id, voucherId);
    }

    private void assertNoReturnTask(long id) {
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM tb_stock_outbox WHERE order_id=?",
                Integer.class, id).intValue());
    }

    private boolean returned(long id) {
        return db.queryForObject("SELECT COUNT(*) FROM tb_stock_outbox WHERE order_id=? AND status=1",
                Integer.class, id) == 1;
    }

    private void assertReturned(long id, int voucherId) throws Exception {
        await("未完成库存归还，orderId=" + id, () -> returned(id));
        VoucherOrder order = orders.getById(id);
        assertEquals(4, order.getStatus().intValue());
        assertNull(order.getPayTime());
        assertEquals(2, stock(voucherId));
        assertEquals("2", redis.opsForHash().get("seckill:coupon:" + voucherId, "stock"));
        assertFalse(redis.hasKey("seckill:orders:" + voucherId + ":" + USER));
    }

    // 独立读取测试分区，确认初次投递和定时补发都到达 Kafka，且不改变业务消费组的位点。
    private long awaitDuplicate(TopicPartition partition, long id) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "127.0.0.1:9092");
        props.put("enable.auto.commit", "false");
        try (KafkaConsumer<String, String> observer = new KafkaConsumer<>(props,
                new StringDeserializer(), new StringDeserializer())) {
            observer.assign(Collections.singletonList(partition));
            observer.seekToBeginning(Collections.singletonList(partition));
            long deadline = System.nanoTime() + SECONDS.toNanos(30);
            String first = null;
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : observer.poll(Duration.ofMillis(500))) {
                    if (!String.valueOf(id).equals(record.key())) continue;
                    if (first != null) {
                        assertEquals(first, record.value(), "补发消息内容发生变化");
                        return record.offset();
                    }
                    first = record.value();
                }
            }
            return fail("Kafka 未收到同一订单的两次投递");
        }
    }

    private long reserve(long voucherId) {
        Result result = asUser(USER, () -> orders.seckillVoucher(voucherId));
        assertTrue(result.getSuccess(), result.getErrorMsg());
        return (Long) result.getData();
    }

    private Result asUser(long userId, Supplier<Result> action) {
        UserDTO user = new UserDTO();
        user.setId(userId);
        UserHolder.saveUser(user);
        try {
            return action.get();
        } finally {
            UserHolder.removeUser();
        }
    }

    private void broker(String operation) throws Exception {
        Process process = new ProcessBuilder("docker", operation, System.getenv("SECKILL_KAFKA_CONTAINER"))
                .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(
                        new File("target/surefire-reports/seckill-broker.log"))).start();
        assertTrue(process.waitFor(15, SECONDS), operation);
        assertEquals(0, process.exitValue(), operation);
    }

    private int attempts(long id) {
        return Integer.parseInt(redis.opsForHash().get(RECORD + id, "attempt").toString());
    }

    private void assertCompleted(long id, int voucherId) throws Exception {
        await("未完成建单或待发记录未清理，orderId=" + id, () -> count(voucherId) == 1
                && !redis.hasKey(RECORD + id) && redis.opsForZSet().score(DUE, String.valueOf(id)) == null);
        assertEquals(id, db.queryForObject("SELECT id FROM tb_voucher_order WHERE voucher_id=? AND user_id=?",
                Long.class, voucherId, USER).longValue());
        assertEquals(1, stock(voucherId));
        assertReserved(id, voucherId);
    }

    private void assertReserved(long id, int voucherId) {
        assertEquals("1", redis.opsForHash().get("seckill:coupon:" + voucherId, "stock"));
        assertEquals(String.valueOf(id), redis.opsForValue().get("seckill:orders:" + voucherId + ":" + USER));
    }

    private int count(int voucherId) {
        return db.queryForObject("SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=?", Integer.class, voucherId);
    }

    private int stock(int voucherId) {
        return db.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id=?", Integer.class, voucherId);
    }

    private void await(String failure, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + SECONDS.toNanos(60);
        while (!condition.call()) {
            if (System.nanoTime() > deadline) fail(failure);
            Thread.sleep(200);
        }
    }
}
