package com.example.nats.core;

import com.example.nats.api.QueueState;
import com.example.nats.api.QueueStats;
import com.example.nats.config.NatsQueueConfig;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Tracks dynamic activity, dormancy backoff, and metrics per queue.
 * Coordinates fair round-robin progression across 100 queues (90 empty, 5 warm, 5 hot)
 * while ensuring zero polling penalty on empty queues and instant wakeup on message arrival.
 */
public final class AdaptiveQueueStateTracker {

    private final List<String> queueNames;
    private final Map<String, Integer> queueIndexMap;
    private final int totalQueues;

    private final long initialBackoffNanos;
    private final long maxBackoffNanos;

    // Per-queue state arrays for cache efficiency and ultra-fast round-robin indexing
    private final long[] backoffUntilNanos;
    private final int[] consecutiveEmptyPolls;
    private final AtomicLong[] enqueuedCounts;
    private final AtomicLong[] dequeuedCounts;
    private final AtomicLong[] ackCounts;
    private final AtomicLong[] nakCounts;
    private final long[] lastActiveTimestamps;

    // Concurrency control for waiting when all queues are dormant
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition messageAvailableCondition = lock.newCondition();

    private final java.util.concurrent.atomic.AtomicInteger currentRoundRobinIndex = new java.util.concurrent.atomic.AtomicInteger(0);

    public AdaptiveQueueStateTracker(NatsQueueConfig config) {
        this.queueNames = List.copyOf(config.queueNames());
        this.totalQueues = queueNames.size();
        this.queueIndexMap = new ConcurrentHashMap<>(totalQueues);

        for (int i = 0; i < totalQueues; i++) {
            queueIndexMap.put(queueNames.get(i), i);
        }

        this.initialBackoffNanos = config.emptyQueueInitialBackoff().toNanos();
        this.maxBackoffNanos = config.emptyQueueMaxBackoff().toNanos();

        this.backoffUntilNanos = new long[totalQueues];
        this.consecutiveEmptyPolls = new int[totalQueues];
        this.enqueuedCounts = new AtomicLong[totalQueues];
        this.dequeuedCounts = new AtomicLong[totalQueues];
        this.ackCounts = new AtomicLong[totalQueues];
        this.nakCounts = new AtomicLong[totalQueues];
        this.lastActiveTimestamps = new long[totalQueues];

        long nowNanos = System.nanoTime();
        for (int i = 0; i < totalQueues; i++) {
            enqueuedCounts[i] = new AtomicLong(0);
            dequeuedCounts[i] = new AtomicLong(0);
            ackCounts[i] = new AtomicLong(0);
            nakCounts[i] = new AtomicLong(0);
            lastActiveTimestamps[i] = nowNanos;
        }
    }

    /**
     * Finds the next eligible queue index in fair round-robin order.
     * Skips queues that are currently in empty backoff.
     * If all queues are backed off, optionally waits up to maxWaitTimeout.
     *
     * @param maxWait Maximum duration to wait if all queues are currently backed off.
     * @return Index of the next eligible queue to poll, or -1 if timeout expired with no eligible queues.
     * @throws InterruptedException if interrupted while waiting.
     */
    public int getNextEligibleQueueIndex(Duration maxWait) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + maxWait.toNanos();

        while (true) {
            long now = System.nanoTime();
            int startIndex = Math.floorMod(currentRoundRobinIndex.getAndIncrement(), totalQueues);
            long earliestBackoffExpiry = Long.MAX_VALUE;

            // Single circular pass over all queues starting from atomic offset
            for (int step = 0; step < totalQueues; step++) {
                int index = (startIndex + step) % totalQueues;
                long backoffUntil = backoffUntilNanos[index];

                if (now >= backoffUntil) {
                    return index;
                } else if (backoffUntil < earliestBackoffExpiry) {
                    earliestBackoffExpiry = backoffUntil;
                }
            }

            // All queues are currently backed off (all empty)
            long remainingTimeoutNanos = deadlineNanos - now;
            if (remainingTimeoutNanos <= 0) {
                return -1; // Timed out
            }

            long waitNanos = Math.min(remainingTimeoutNanos, Math.max(1_000_000L, earliestBackoffExpiry - now));
            lock.lock();
            try {
                // Recheck if any queue woke up before waiting
                now = System.nanoTime();
                for (int step = 0; step < totalQueues; step++) {
                    int index = (startIndex + step) % totalQueues;
                    if (now >= backoffUntilNanos[index]) {
                        return index;
                    }
                }
                messageAvailableCondition.awaitNanos(waitNanos);
            } finally {
                lock.unlock();
            }
        }
    }

    /**
     * Records a successful message retrieval (hit) for a queue.
     * Resets backoff and marks queue as active.
     */
    public void recordHit(int queueIndex) {
        if (queueIndex >= 0 && queueIndex < totalQueues) {
            consecutiveEmptyPolls[queueIndex] = 0;
            backoffUntilNanos[queueIndex] = 0;
            dequeuedCounts[queueIndex].incrementAndGet();
            lastActiveTimestamps[queueIndex] = System.nanoTime();
        }
    }

    /**
     * Records an empty poll (miss) for a queue.
     * Applies exponential/capped backoff to prevent polling overhead on empty queues.
     */
    public void recordMiss(int queueIndex) {
        if (queueIndex >= 0 && queueIndex < totalQueues) {
            int emptyCount = ++consecutiveEmptyPolls[queueIndex];
            long backoff = initialBackoffNanos * (1L << Math.min(emptyCount - 1, 6));
            backoff = Math.min(backoff, maxBackoffNanos);
            backoffUntilNanos[queueIndex] = System.nanoTime() + backoff;
        }
    }

    /**
     * Notifies tracker that a message was enqueued to a specific queue.
     * Instantly clears backoff and wakes up waiting consumers.
     */
    public void notifyEnqueued(String queueName) {
        Integer index = queueIndexMap.get(queueName);
        if (index != null) {
            int idx = index;
            enqueuedCounts[idx].incrementAndGet();
            backoffUntilNanos[idx] = 0;
            consecutiveEmptyPolls[idx] = 0;
            lastActiveTimestamps[idx] = System.nanoTime();

            lock.lock();
            try {
                messageAvailableCondition.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }

    public void recordAck(String queueName) {
        Integer index = queueIndexMap.get(queueName);
        if (index != null) {
            ackCounts[index].incrementAndGet();
        }
    }

    public void recordNak(String queueName) {
        Integer index = queueIndexMap.get(queueName);
        if (index != null) {
            nakCounts[index].incrementAndGet();
        }
    }

    public boolean isQueueActive(String queueName) {
        Integer index = queueIndexMap.get(queueName);
        if (index == null) return false;
        long now = System.nanoTime();
        return now >= backoffUntilNanos[index] && consecutiveEmptyPolls[index] == 0;
    }

    public Optional<QueueStats> getQueueStats(String queueName) {
        Integer index = queueIndexMap.get(queueName);
        if (index == null) return Optional.empty();

        int idx = index;
        long enq = enqueuedCounts[idx].get();
        long deq = dequeuedCounts[idx].get();
        long ack = ackCounts[idx].get();
        long nak = nakCounts[idx].get();
        long pending = Math.max(0, enq - deq);
        long lastActive = lastActiveTimestamps[idx];
        Instant lastInstant = Instant.now().minusNanos(Math.max(0, System.nanoTime() - lastActive));

        QueueState state;
        if (enq == 0 && deq == 0) {
            state = QueueState.EMPTY;
        } else if (consecutiveEmptyPolls[idx] > 0) {
            state = QueueState.DORMANT;
        } else if (enq > 1000) {
            state = QueueState.HOT;
        } else if (enq > 100) {
            state = QueueState.WARM;
        } else {
            state = QueueState.ACTIVE;
        }

        return Optional.of(new QueueStats(queueName, enq, deq, ack, nak, pending, lastInstant, state));
    }

    public Map<String, QueueStats> getAllQueueStats() {
        Map<String, QueueStats> map = new LinkedHashMap<>(totalQueues);
        for (String name : queueNames) {
            getQueueStats(name).ifPresent(stats -> map.put(name, stats));
        }
        return Collections.unmodifiableMap(map);
    }

    public List<String> getQueueNames() {
        return queueNames;
    }

    public String getQueueName(int index) {
        if (index >= 0 && index < totalQueues) {
            return queueNames.get(index);
        }
        return null;
    }

    public int getTotalQueues() {
        return totalQueues;
    }
}
