package com.example.nats;

import com.example.nats.api.QueueMessage;
import com.example.nats.benchmark.FairnessMetricsCollector;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FairnessMetricsCollectorTest {

    @Test
    @DisplayName("Jain's Fairness Index should be 1.0 for perfectly equal message distribution")
    void testPerfectFairnessIndex() {
        FairnessMetricsCollector collector = new FairnessMetricsCollector();
        List<String> queues = List.of("queue_001", "queue_002", "queue_003", "queue_004");

        for (String q : queues) {
            for (int i = 0; i < 100; i++) {
                collector.recordMessage(new QueueMessage(q, "msg-" + i, new byte[100], null, i, null, null));
            }
        }

        double jainIndex = collector.calculateJainsFairnessIndex(queues);
        assertEquals(1.0, jainIndex, 0.0001, "Equal distribution must yield Jain index of 1.0");
    }

    @Test
    @DisplayName("Jain's Fairness Index should reflect unequal distribution accurately")
    void testUnequalFairnessIndex() {
        FairnessMetricsCollector collector = new FairnessMetricsCollector();
        List<String> queues = List.of("queue_001", "queue_002");

        // 100 to q1, 0 to q2 -> (100)^2 / (2 * 100^2) = 10000 / 20000 = 0.5
        for (int i = 0; i < 100; i++) {
            collector.recordMessage(new QueueMessage("queue_001", "msg-" + i, new byte[100], null, i, null, null));
        }

        double jainIndex = collector.calculateJainsFairnessIndex(queues);
        assertEquals(0.5, jainIndex, 0.0001, "Jain index for 1 active out of 2 queues must be 0.5");
    }

    @Test
    @DisplayName("Turn interleaving ratio should be 100% for strictly alternating round-robin")
    void testTurnInterleavingRatio() {
        FairnessMetricsCollector collector = new FairnessMetricsCollector();
        List<String> queues = List.of("queue_001", "queue_002", "queue_003");

        for (int round = 0; round < 10; round++) {
            for (String q : queues) {
                collector.recordMessage(new QueueMessage(q, "msg-" + round, new byte[100], null, round, null, null));
            }
        }

        double interleaving = collector.calculateTurnInterleavingRatio();
        assertEquals(1.0, interleaving, 0.0001, "Alternating sequence must yield 1.0 interleaving ratio");
    }
}
