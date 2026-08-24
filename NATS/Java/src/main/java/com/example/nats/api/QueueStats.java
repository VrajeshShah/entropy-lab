package com.example.nats.api;

import java.time.Instant;

/**
 * Real-time operational metrics for an individual queue.
 *
 * @param queueName         Unique name of the queue.
 * @param enqueuedCount     Total number of messages successfully enqueued.
 * @param dequeuedCount     Total number of messages dequeued via fair round-robin.
 * @param ackCount          Total number of messages explicitly acknowledged.
 * @param nakCount          Total number of messages negatively acknowledged.
 * @param pendingCount      Estimated pending messages in the durable consumer.
 * @param lastActiveTime    Instant when the queue was last polled or processed.
 * @param state             Current lifecycle state (EMPTY, WARM, HOT, ACTIVE, DORMANT).
 */
public record QueueStats(
        String queueName,
        long enqueuedCount,
        long dequeuedCount,
        long ackCount,
        long nakCount,
        long pendingCount,
        Instant lastActiveTime,
        QueueState state
) {}
