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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DeduplicationTest {

    private static final Logger log = LoggerFactory.getLogger(DeduplicationTest.class);
    private static final String NATS_URL = System.getenv().getOrDefault("NATS_URL", "nats://localhost:4222");

    private static NatsQueueConfig config;
    private static NatsDistributedQueue queue;

    @BeforeAll
    static void setUp() {
        config = NatsQueueConfig.builder()
                .natsUrl(NATS_URL)
                .streamName("DEDUP_TEST_STREAM")
                .subjectPrefix("dedup_queues.")
                .totalQueues(5)
                .queueNamePrefix("dq_")
                .duplicateWindow(Duration.ofMinutes(2))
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
    @DisplayName("Duplicate message publish within duplicateWindow should be detected by NATS and delivered exactly once")
    void testExactMessageDeduplication() throws InterruptedException {
        String targetQueue = "dq_001";
        String messageId = "txn-" + UUID.randomUUID();
        byte[] payload = PayloadGenerator.generate10KbPayload(targetQueue, 1);

        log.info("--------------------------------------------------------------------------------");
        log.info("Testing idempotent deduplication for message ID: {}", messageId);
        log.info("--------------------------------------------------------------------------------");

        // First publish: should succeed normally (not duplicate)
        PublishAck ack1 = queue.enqueueWithId(targetQueue, messageId, payload);
        assertNotNull(ack1);
        assertFalse(ack1.isDuplicate(), "First publish must NOT be flagged as duplicate");
        log.info("First publish succeeded: stream sequence {}", ack1.getSeqno());

        // Second publish with the SAME messageId: should be flagged as duplicate by JetStream
        PublishAck ack2 = queue.enqueueWithId(targetQueue, messageId, payload);
        assertNotNull(ack2);
        assertTrue(ack2.isDuplicate(), "Second publish with same messageId MUST be flagged as duplicate!");
        log.info("Second publish acknowledged as duplicate: isDuplicate = {}", ack2.isDuplicate());

        // Consumer polls: must receive EXACTLY ONE message
        QueueMessage received = queue.dequeueFair(Duration.ofSeconds(2));
        assertNotNull(received, "Should receive the single valid message");
        assertEquals(messageId, received.messageId());
        queue.ack(received);

        // Next poll must be null (0 duplicate copies in stream)
        QueueMessage duplicateCheck = queue.dequeueFair(Duration.ofMillis(300));
        assertNull(duplicateCheck, "Stream must NOT contain a duplicate message on disk!");
        log.info("Verified: Only 1 copy of message was stored and delivered (0 duplicates)");
    }

    @Test
    @Order(2)
    @DisplayName("Bulk publish with 50% re-transmissions should yield exactly 50 unique dequeued messages")
    void testBulkDeduplicationStream() throws InterruptedException {
        String targetQueue = "dq_002";
        int uniqueMessages = 50;
        String runId = UUID.randomUUID().toString();

        log.info("Publishing {} unique messages twice (100 total publish attempts) with runId {}...",
                uniqueMessages, runId);

        int duplicateAcks = 0;
        int uniqueAcks = 0;

        // First pass: 50 unique messages
        for (int i = 1; i <= uniqueMessages; i++) {
            String msgId = "bulk-" + runId + "-" + i;
            byte[] payload = PayloadGenerator.generate10KbPayload(targetQueue, i);
            PublishAck ack = queue.enqueueWithId(targetQueue, msgId, payload);
            if (ack.isDuplicate()) duplicateAcks++;
            else uniqueAcks++;
        }

        // Second pass: retry all 50 messages with identical IDs
        for (int i = 1; i <= uniqueMessages; i++) {
            String msgId = "bulk-" + runId + "-" + i;
            byte[] payload = PayloadGenerator.generate10KbPayload(targetQueue, i);
            PublishAck ack = queue.enqueueWithId(targetQueue, msgId, payload);
            if (ack.isDuplicate()) duplicateAcks++;
            else uniqueAcks++;
        }

        assertEquals(50, uniqueAcks, "Expected exactly 50 unique acks");
        assertEquals(50, duplicateAcks, "Expected exactly 50 duplicate acks from broker");
        log.info("Publish results: {} unique acks, {} duplicate acks filtered by NATS broker",
                uniqueAcks, duplicateAcks);

        // Dequeue and count messages
        List<QueueMessage> dequeued = new ArrayList<>();
        while (true) {
            QueueMessage msg = queue.dequeueFair(Duration.ofMillis(200));
            if (msg == null) break;
            queue.ack(msg);
            dequeued.add(msg);
        }

        assertEquals(50, dequeued.size(), "Consumer must receive exactly 50 unique messages (0 duplicates)");
        log.info("Consumer verified: Successfully drained {} unique messages with zero duplicates", dequeued.size());
    }
}
