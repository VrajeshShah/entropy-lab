package com.example.nats;

import com.example.nats.api.IDistributedQueue;
import com.example.nats.api.QueueMessage;
import com.example.nats.api.QueueStats;
import com.example.nats.benchmark.PayloadGenerator;
import com.example.nats.config.NatsQueueConfig;
import com.example.nats.core.NatsDistributedQueue;
import com.example.nats.core.StreamManager;
import io.nats.client.Connection;
import io.nats.client.Nats;
import io.nats.client.api.ConsumerInfo;
import io.nats.client.api.PublishAck;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamInfo;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class IDistributedQueueIntegrationTest {

    private static final String NATS_URL = System.getenv().getOrDefault("NATS_URL", "nats://localhost:4222");
    private static boolean natsAvailable = false;
    private static NatsQueueConfig config;

    @BeforeAll
    static void checkNatsAvailability() {
        try (Connection conn = Nats.connect(NATS_URL)) {
            natsAvailable = conn.getStatus() == Connection.Status.CONNECTED;
        } catch (Exception e) {
            natsAvailable = false;
        }

        config = NatsQueueConfig.builder()
                .natsUrl(NATS_URL)
                .streamName("TEST_DISTRIBUTED_QUEUES_STREAM")
                .subjectPrefix("test_queues.")
                .totalQueues(100)
                .queueNamePrefix("tqueue_")
                .storageType(StorageType.File) // Persistent stream
                .ackWait(Duration.ofSeconds(10))
                .emptyQueueInitialBackoff(Duration.ofMillis(5))
                .emptyQueueMaxBackoff(Duration.ofMillis(50))
                .pullTimeout(Duration.ofMillis(1))
                .build();
    }

    @BeforeEach
    void purgeStreamBeforeEach() {
        if (natsAvailable) {
            try (StreamManager sm = new StreamManager(config)) {
                sm.initialize();
                sm.purgeStream();
            } catch (Exception ignored) {
            }
        }
    }

    @Test
    @Order(1)
    @DisplayName("Should initialize single persistent JetStream stream and 100 durable consumers")
    void testStreamAnd100DurableConsumersInitialization() {
        assumeTrue(natsAvailable, "NATS server is not running at " + NATS_URL);

        try (StreamManager sm = new StreamManager(config)) {
            sm.initialize();

            // Verify Stream is File-backed (persistent)
            StreamInfo streamInfo = sm.getJetStreamManagement().getStreamInfo(config.streamName());
            assertNotNull(streamInfo);
            assertEquals(config.streamName(), streamInfo.getConfiguration().getName());
            assertEquals(StorageType.File, streamInfo.getConfiguration().getStorageType(), "Must be StorageType.File (persistent)");

            // Verify 100 Durable Consumers: durableName == queueName
            List<String> queues = config.queueNames();
            assertEquals(100, queues.size());

            for (String queueName : queues) {
                String durableName = config.durableNameForQueue(queueName);
                ConsumerInfo consumerInfo = sm.getJetStreamManagement().getConsumerInfo(config.streamName(), durableName);
                assertNotNull(consumerInfo, "Consumer info must exist for " + queueName);
                assertEquals(durableName, consumerInfo.getName(), "Consumer name must equal durableName");
                assertEquals(config.subjectForQueue(queueName), consumerInfo.getConsumerConfiguration().getFilterSubject());
            }
        } catch (Exception e) {
            fail("Failed initializing stream and durable consumers", e);
        }
    }

    @Test
    @Order(2)
    @DisplayName("Should enqueue and dequeue 10KB message with explicit ACK")
    void testEnqueueDequeue10KbWithAck() throws InterruptedException {
        assumeTrue(natsAvailable, "NATS server is not running at " + NATS_URL);

        try (IDistributedQueue queue = new NatsDistributedQueue(config)) {
            String targetQueue = config.queueNames().get(4);
            byte[] payload10Kb = PayloadGenerator.generate10KbPayload(targetQueue, 101L);

            PublishAck pubAck = queue.enqueue(targetQueue, payload10Kb, Map.of("X-Custom-Header", "TestVal"));
            assertNotNull(pubAck);
            assertTrue(pubAck.getSeqno() > 0);

            // Fair round-robin dequeue
            QueueMessage msg = queue.dequeueFair(Duration.ofSeconds(3));
            assertNotNull(msg, "Must dequeue enqueued message");
            assertEquals(targetQueue, msg.queueName());
            assertEquals(10 * 1024, msg.payloadSizeBytes());
            assertTrue(PayloadGenerator.validatePayload(msg.data()));
            assertEquals("TestVal", msg.headers().get("X-Custom-Header"));

            // Explicit ACK
            queue.ack(msg);

            Optional<QueueStats> stats = queue.getQueueStats(targetQueue);
            assertTrue(stats.isPresent());
            assertEquals(1, stats.get().dequeuedCount());
            assertEquals(1, stats.get().ackCount());
        }
    }

    @Test
    @Order(3)
    @DisplayName("Should handle NAK and redelivery with explicit AckPolicy")
    void testNakAndRedelivery() throws InterruptedException {
        assumeTrue(natsAvailable, "NATS server is not running at " + NATS_URL);

        try (IDistributedQueue queue = new NatsDistributedQueue(config)) {
            String targetQueue = config.queueNames().get(9);
            byte[] payload = PayloadGenerator.generate10KbPayload(targetQueue, 202L);

            queue.enqueue(targetQueue, payload);

            // First dequeue -> NAK
            QueueMessage msg1 = queue.dequeueFair(Duration.ofSeconds(3));
            assertNotNull(msg1);
            assertEquals(targetQueue, msg1.queueName());
            queue.nak(msg1);

            // Redelivered message dequeue
            QueueMessage msg2 = queue.dequeueFair(Duration.ofSeconds(3));
            assertNotNull(msg2, "Message should be redelivered after NAK");
            assertEquals(targetQueue, msg2.queueName());
            queue.ack(msg2);
        }
    }

    @Test
    @Order(4)
    @DisplayName("Should perform fair round-robin scheduling across 90 empty, 5 warm, and 5 hot queues")
    void testFairRoundRobinAcross100Queues() throws InterruptedException {
        assumeTrue(natsAvailable, "NATS server is not running at " + NATS_URL);

        try (IDistributedQueue queue = new NatsDistributedQueue(config)) {
            if (queue instanceof NatsDistributedQueue ndq) {
                ndq.getStreamManager().purgeStream();
            }

            List<String> allQueues = queue.getRegisteredQueues();
            List<String> emptyQueues = allQueues.subList(0, 90);
            List<String> warmQueues = allQueues.subList(90, 95);
            List<String> hotQueues = allQueues.subList(95, 100);

            int warmCount = 10;
            int hotCount = 50;
            int totalExpected = (warmQueues.size() * warmCount) + (hotQueues.size() * hotCount);

            // Publish messages asynchronously to Warm & Hot queues (leaving 90 empty)
            List<CompletableFuture<PublishAck>> futures = new ArrayList<>();
            for (String wq : warmQueues) {
                for (int i = 1; i <= warmCount; i++) {
                    futures.add(queue.enqueueAsync(wq, PayloadGenerator.generate10KbPayload(wq, i)));
                }
            }
            for (String hq : hotQueues) {
                for (int i = 1; i <= hotCount; i++) {
                    futures.add(queue.enqueueAsync(hq, PayloadGenerator.generate10KbPayload(hq, i)));
                }
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

            // Dequeue all messages using fair round-robin
            Map<String, Integer> receivedPerQueue = new HashMap<>();
            List<String> orderOfArrival = new ArrayList<>();

            for (int i = 0; i < totalExpected; i++) {
                QueueMessage msg = queue.dequeueFair(Duration.ofSeconds(2));
                assertNotNull(msg, "Message " + (i + 1) + " must not be null");
                queue.ack(msg);

                receivedPerQueue.merge(msg.queueName(), 1, Integer::sum);
                orderOfArrival.add(msg.queueName());
            }

            // Verify counts
            for (String wq : warmQueues) {
                assertEquals(warmCount, receivedPerQueue.getOrDefault(wq, 0));
            }
            for (String hq : hotQueues) {
                assertEquals(hotCount, receivedPerQueue.getOrDefault(hq, 0));
            }
            for (String eq : emptyQueues) {
                assertEquals(0, receivedPerQueue.getOrDefault(eq, 0), "Empty queue must not produce messages");
            }

            // Verify fair interleaving in the initial concurrent window (first 20 messages)
            // Hot queues must not starve warm queues!
            Set<String> distinctInFirstWindow = new HashSet<>(orderOfArrival.subList(0, Math.min(20, orderOfArrival.size())));
            assertTrue(distinctInFirstWindow.size() >= 8,
                    "First window of messages should be fairly distributed across multiple distinct active queues, got: " + distinctInFirstWindow.size());
        }
    }
}
