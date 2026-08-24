package com.example.nats;

import com.example.nats.api.IDistributedQueue;
import com.example.nats.api.QueueMessage;
import com.example.nats.benchmark.PayloadGenerator;
import com.example.nats.config.NatsQueueConfig;
import com.example.nats.core.NatsDistributedQueue;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ScheduledDeliveryTest {

    private static final Logger log = LoggerFactory.getLogger(ScheduledDeliveryTest.class);
    private static final String NATS_URL = System.getenv().getOrDefault("NATS_URL", "nats://localhost:4222");

    private static NatsQueueConfig config;
    private static NatsDistributedQueue queue;

    @BeforeAll
    static void setUp() {
        config = NatsQueueConfig.builder()
                .natsUrl(NATS_URL)
                .streamName("SCHEDULED_DELIVERY_STREAM")
                .subjectPrefix("sched_queues.")
                .totalQueues(5)
                .queueNamePrefix("sq_")
                .emptyQueueInitialBackoff(Duration.ofMillis(20))
                .emptyQueueMaxBackoff(Duration.ofMillis(200))
                .pullTimeout(Duration.ofMillis(10))
                .build();

        queue = new NatsDistributedQueue(config);
        queue.getStreamManager().purgeStream();
    }

    @AfterAll
    static void tearDown() {
        if (queue != null) {
            queue.close();
        }
    }

    @BeforeEach
    void purge() {
        queue.getStreamManager().purgeStream();
    }

    @Test
    @Order(1)
    @DisplayName("Broker should hold scheduled message and deliver only after delay expires with precise delta tracking")
    void testScheduledMessageDeliveryDelta() throws InterruptedException {
        String targetQueue = "sq_001";
        Duration delay = Duration.ofSeconds(3); // 3 seconds scheduled delay

        byte[] payload = PayloadGenerator.generate10KbPayload(targetQueue, 1);
        Instant publishedAt = Instant.now();
        Instant expectedDeliveryTime = publishedAt.plus(delay);

        log.info("--------------------------------------------------------------------------------");
        log.info("Publishing scheduled message with broker-side delay: {} seconds", delay.toSeconds());
        log.info("Published at         : {}", publishedAt);
        log.info("Expected delivery at : {}", expectedDeliveryTime);
        log.info("--------------------------------------------------------------------------------");

        queue.enqueueDelayed(targetQueue, payload, delay);

        // 1. Poll immediately (before delay expires) - broker must hold the message (0 delivered)
        long earlyPollStart = System.currentTimeMillis();
        QueueMessage earlyMsg = queue.dequeueFair(Duration.ofMillis(500));
        long earlyPollEnd = System.currentTimeMillis();

        assertNull(earlyMsg, "Message must NOT be delivered before scheduled delay expires!");
        log.info("Verified: Immediate poll returned null as expected (held at broker for {} ms)",
                (earlyPollEnd - earlyPollStart));

        // 2. Poll until delivery occurs after delay expires
        QueueMessage deliveredMsg = null;
        Instant deliveredAt = null;

        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadlineNanos) {
            deliveredMsg = queue.dequeueFair(Duration.ofMillis(200));
            if (deliveredMsg != null) {
                deliveredAt = Instant.now();
                queue.ack(deliveredMsg);
                break;
            }
            Thread.sleep(100);
        }

        assertNotNull(deliveredMsg, "Scheduled message should be delivered after delay expires!");
        assertNotNull(deliveredAt, "Delivery timestamp must be recorded");

        // 3. Compute Delta: deliveredAt - expectedDeliveryTime
        long deltaMs = Duration.between(expectedDeliveryTime, deliveredAt).toMillis();
        double deltaSec = deltaMs / 1000.0;

        log.info("================================================================================");
        log.info("                       SCHEDULED DELIVERY DELTA REPORT                          ");
        log.info("================================================================================");
        log.info("  Target Queue Name      : {}", targetQueue);
        log.info("  Scheduled Delay        : {} seconds ({} ms)", delay.toSeconds(), delay.toMillis());
        log.info("  Published Timestamp    : {}", publishedAt);
        log.info("  Expected Delivery Time : {}", expectedDeliveryTime);
        log.info("  Actual Delivery Time   : {}", deliveredAt);
        log.info("  Total Elapsed Time     : {} ms", Duration.between(publishedAt, deliveredAt).toMillis());
        log.info("  Delivery Delta (Jitter): {} ms ({:.3f} sec after scheduled target)", deltaMs, deltaSec);
        log.info("================================================================================");

        // Delta should be >= 0 (not early) and within a tight SLA window (e.g. < 500ms jitter)
        assertTrue(deltaMs >= -50, "Message was delivered too early! Delta: " + deltaMs + " ms");
        assertTrue(deltaMs < 1000, "Delivery jitter exceeded SLA window! Delta: " + deltaMs + " ms");
        assertTrue(PayloadGenerator.validatePayload(deliveredMsg.data()), "10KB payload integrity verified");
    }

    @Test
    @Order(2)
    @DisplayName("Messages with different scheduled delays should arrive in delay order (multi-delay interleaving)")
    void testMultiDelayInterleaving() throws InterruptedException {
        String queue1 = "sq_001";
        String queue2 = "sq_002";

        // Msg A: 4 seconds delay
        // Msg B: 1 second delay
        // Even though Msg A is published first, Msg B must be delivered FIRST!
        byte[] payloadA = PayloadGenerator.generate10KbPayload(queue1, 100);
        byte[] payloadB = PayloadGenerator.generate10KbPayload(queue2, 200);

        log.info("Publishing Msg A with 4s delay to {}", queue1);
        queue.enqueueDelayed(queue1, payloadA, Duration.ofSeconds(4));

        log.info("Publishing Msg B with 1s delay to {}", queue2);
        queue.enqueueDelayed(queue2, payloadB, Duration.ofSeconds(1));

        List<QueueMessage> receivedOrder = new ArrayList<>();
        Instant start = Instant.now();

        while (receivedOrder.size() < 2 && Duration.between(start, Instant.now()).toSeconds() < 10) {
            QueueMessage msg = queue.dequeueFair(Duration.ofMillis(200));
            if (msg != null) {
                queue.ack(msg);
                receivedOrder.add(msg);
                log.info("Received message on queue {} after {} ms",
                        msg.queueName(), Duration.between(start, Instant.now()).toMillis());
            }
            Thread.sleep(100);
        }

        assertEquals(2, receivedOrder.size(), "Both scheduled messages must be received");
        assertEquals(queue2, receivedOrder.get(0).queueName(), "Msg B (1s delay) must arrive BEFORE Msg A (4s delay)");
        assertEquals(queue1, receivedOrder.get(1).queueName(), "Msg A (4s delay) must arrive second");
    }
}
