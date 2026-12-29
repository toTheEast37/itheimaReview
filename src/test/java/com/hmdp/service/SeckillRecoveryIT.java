package com.hmdp.service;

import com.hmdp.HmDianPingApplication;
import com.hmdp.dto.Result;
import com.hmdp.dto.UserDTO;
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
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.Callable;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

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
                "--seckill.outbox.confirm-after-ms=5000");
        redis = app.getBean(StringRedisTemplate.class);
        db = app.getBean(JdbcTemplate.class);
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
        UserDTO user = new UserDTO();
        user.setId(USER);
        UserHolder.saveUser(user);
        try {
            Result result = app.getBean(IVoucherOrderService.class).seckillVoucher(voucherId);
            assertTrue(result.getSuccess(), result.getErrorMsg());
            return (Long) result.getData();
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
