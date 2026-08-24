package com.example.nats;

import com.example.nats.api.IDistributedQueue;
import com.example.nats.api.QueueMessage;
import com.example.nats.benchmark.PayloadGenerator;
import com.example.nats.config.NatsQueueConfig;
import com.example.nats.core.NatsDistributedQueue;
import io.nats.client.api.PublishAck;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DeadLetterQueueTest {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterQueueTest.class);
    private static final String NATS_URL = System.getenv().getOrDefault("NATS_URL", "nats://localhost:4222");

    private static NatsQueueConfig config;
    private static NatsDistributedQueue queue;

    @BeforeAll
    static void setUp() {
        config = NatsQueueConfig.builder()
                .natsUrl(NATS_URL)
                .streamName("DLQ_TEST_STREAM")
                .subjectPrefix("dlq_test_q.")
                .dlqSubjectPrefix("dlq_test_q.dlq.")
                .totalQueues(5)
                .queueNamePrefix("dlq_q_")
                .maxRedeliveries(3)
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
    @DisplayName("Poison pill message should be diverted to DLQ and unblock subsequent valid messages on the same queue")
    void testPoisonPillDivertedToDlqAndQueueUnblocked() throws InterruptedException {
        String targetQueue = "dlq_q_001";

        // 1. Enqueue 1 Poison Pill message
        byte[] poisonPayload = "POISON_PILL: INVALID JSON CORRUPTED DATA".getBytes(StandardCharsets.UTF_8);
        queue.enqueue(targetQueue, poisonPayload);

        // 2. Enqueue 5 Valid 10KB messages right after the poison pill
        for (int i = 1; i <= 5; i++) {
            byte[] validPayload = PayloadGenerator.generate10KbPayload(targetQueue, i);
            queue.enqueue(targetQueue, validPayload);
        }

        log.info("Enqueued 1 poison pill followed by 5 valid messages to {}", targetQueue);

        List<QueueMessage> processedValidMessages = new ArrayList<>();
        int dlqDiverted = 0;

        // 3. Consumer processing loop
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline && processedValidMessages.size() < 5) {
            QueueMessage msg = queue.dequeueFair(Duration.ofMillis(200));
            if (msg != null) {
                // Check if message is a poison pill (fails payload validation or has poison marker)
                String body = new String(msg.data(), StandardCharsets.UTF_8);
                if (body.startsWith("POISON_PILL")) {
                    log.warn("🚨 Detected poison pill on queue {} seq {}. Diverting to DLQ...",
                            msg.queueName(), msg.sequence());
                    PublishAck dlqAck = queue.sendToDlq(msg, "Schema validation failed: Malformed JSON payload");
                    assertNotNull(dlqAck);
                    dlqDiverted++;
                } else {
                    // Valid 10KB message
                    assertTrue(PayloadGenerator.validatePayload(msg.data()), "Payload CRC32 valid");
                    queue.ack(msg);
                    processedValidMessages.add(msg);
                    log.info("Processed valid message #{} (seq {}) on {}",
                            processedValidMessages.size(), msg.sequence(), msg.queueName());
                }
            }
        }

        assertEquals(1, dlqDiverted, "Exactly 1 poison pill must be diverted to DLQ");
        assertEquals(5, processedValidMessages.size(), "All 5 valid messages must be processed without being blocked");

        // 4. Verify DLQ message inspection
        QueueMessage dlqItem = queue.dequeueDlq(targetQueue, Duration.ofSeconds(1));
        assertNotNull(dlqItem, "Poison pill must be retrievable from DLQ");
        assertEquals(targetQueue, dlqItem.queueName());
        assertNotNull(dlqItem.headers(), "DLQ message must contain diagnostic headers");
        assertEquals(targetQueue, dlqItem.headers().get("X-Original-Queue"));
        assertEquals("Schema validation failed: Malformed JSON payload", dlqItem.headers().get("X-Failure-Reason"));
        assertNotNull(dlqItem.headers().get("X-Failed-At-Epoch-Ms"));

        log.info("================================================================================");
        log.info("                         DEAD LETTER QUEUE REPORT                               ");
        log.info("================================================================================");
        log.info("  Original Queue        : {}", dlqItem.headers().get("X-Original-Queue"));
        log.info("  Original Sequence     : {}", dlqItem.headers().get("X-Original-Sequence"));
        log.info("  Failure Reason        : {}", dlqItem.headers().get("X-Failure-Reason"));
        log.info("  Delivery Attempts     : {}", dlqItem.headers().get("X-Delivery-Attempts"));
        log.info("  Valid Messages Drained: {} / 5 (100% unblocked)", processedValidMessages.size());
        log.info("================================================================================");
    }

    @Test
    @Order(2)
    @DisplayName("Multi-queue processing isolates poison pills without stalling peer queues")
    void testMultiQueuePoisonIsolation() throws InterruptedException {
        String queueWithPoison = "dlq_q_001";
        String cleanQueue = "dlq_q_002";

        // Queue 1: Poison pill + 2 valid
        queue.enqueue(queueWithPoison, "POISON_PILL: BAD".getBytes(StandardCharsets.UTF_8));
        queue.enqueue(queueWithPoison, PayloadGenerator.generate10KbPayload(queueWithPoison, 1));
        queue.enqueue(queueWithPoison, PayloadGenerator.generate10KbPayload(queueWithPoison, 2));

        // Queue 2: 3 valid messages
        queue.enqueue(cleanQueue, PayloadGenerator.generate10KbPayload(cleanQueue, 1));
        queue.enqueue(cleanQueue, PayloadGenerator.generate10KbPayload(cleanQueue, 2));
        queue.enqueue(cleanQueue, PayloadGenerator.generate10KbPayload(cleanQueue, 3));

        int totalValidProcessed = 0;
        int dlqCount = 0;

        for (int i = 0; i < 15; i++) {
            QueueMessage msg = queue.dequeueFair(Duration.ofMillis(100));
            if (msg == null) break;

            String content = new String(msg.data(), StandardCharsets.UTF_8);
            if (content.startsWith("POISON_PILL")) {
                queue.sendToDlq(msg, "Corrupted record");
                dlqCount++;
            } else {
                queue.ack(msg);
                totalValidProcessed++;
            }
        }

        assertEquals(1, dlqCount, "1 poison pill diverted");
        assertEquals(5, totalValidProcessed, "All 5 valid messages across both queues processed");
    }
}
