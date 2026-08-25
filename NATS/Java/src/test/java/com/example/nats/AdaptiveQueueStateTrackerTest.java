package com.example.nats;

import com.example.nats.api.QueueState;
import com.example.nats.api.QueueStats;
import com.example.nats.config.NatsQueueConfig;
import com.example.nats.core.AdaptiveQueueStateTracker;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class AdaptiveQueueStateTrackerTest {

    @Test
    @DisplayName("Tracker should cycle through queues in round-robin order")
    void testRoundRobinProgression() throws InterruptedException {
        NatsQueueConfig config = NatsQueueConfig.builder()
                .totalQueues(5)
                .emptyQueueInitialBackoff(Duration.ofMillis(10))
                .build();

        AdaptiveQueueStateTracker tracker = new AdaptiveQueueStateTracker(config);

        // First round-robin sequence (starts at index 0)
        int idx1 = tracker.getNextEligibleQueueIndex(Duration.ofMillis(100));
        assertEquals(0, idx1);

        int idx2 = tracker.getNextEligibleQueueIndex(Duration.ofMillis(100));
        assertEquals(1, idx2);

        int idx3 = tracker.getNextEligibleQueueIndex(Duration.ofMillis(100));
        assertEquals(2, idx3);
    }

    @Test
    @DisplayName("Tracker should back off empty queues on miss and resume on enqueue notification")
    void testBackoffAndNotifyEnqueued() throws InterruptedException {
        NatsQueueConfig config = NatsQueueConfig.builder()
                .totalQueues(3)
                .emptyQueueInitialBackoff(Duration.ofMillis(100))
                .emptyQueueMaxBackoff(Duration.ofMillis(500))
                .build();

        AdaptiveQueueStateTracker tracker = new AdaptiveQueueStateTracker(config);
        String q0 = config.queueNames().get(0);

        // Record miss on queue 0
        tracker.recordMiss(0);

        // Queue 0 should now be backed off
        // Next eligible should be queue 1
        int next = tracker.getNextEligibleQueueIndex(Duration.ofMillis(10));
        assertEquals(1, next);

        // Notify that a message was enqueued on queue 0
        tracker.notifyEnqueued(q0);

        Optional<QueueStats> stats = tracker.getQueueStats(q0);
        assertTrue(stats.isPresent());
        assertEquals(1, stats.get().enqueuedCount());
    }

    @Test
    @DisplayName("Tracker should record ACK and NAK metrics accurately")
    void testAckNakMetrics() {
        NatsQueueConfig config = NatsQueueConfig.builder()
                .totalQueues(3)
                .build();

        AdaptiveQueueStateTracker tracker = new AdaptiveQueueStateTracker(config);
        String q0 = config.queueNames().get(0);
        String q1 = config.queueNames().get(1);

        tracker.notifyEnqueued(q0);
        tracker.recordHit(0);
        tracker.recordAck(q0);

        tracker.notifyEnqueued(q1);
        tracker.recordHit(1);
        tracker.recordNak(q1);

        QueueStats stats1 = tracker.getQueueStats(q0).orElseThrow();
        assertEquals(1, stats1.enqueuedCount());
        assertEquals(1, stats1.dequeuedCount());
        assertEquals(1, stats1.ackCount());
        assertEquals(0, stats1.nakCount());

        QueueStats stats2 = tracker.getQueueStats(q1).orElseThrow();
        assertEquals(1, stats2.enqueuedCount());
        assertEquals(1, stats2.dequeuedCount());
        assertEquals(0, stats2.ackCount());
        assertEquals(1, stats2.nakCount());
    }
}
