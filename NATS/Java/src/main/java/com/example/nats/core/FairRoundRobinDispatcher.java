package com.example.nats.core;

import com.example.nats.api.QueueMessage;
import com.example.nats.config.NatsQueueConfig;
import io.nats.client.JetStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * High-performance, starvation-free fair round-robin dispatcher across 100 queues.
 * Dynamically cycles between active queues (warm/hot) in round-robin turns and skips
 * empty/dormant queues in nanoseconds.
 */
public final class FairRoundRobinDispatcher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(FairRoundRobinDispatcher.class);

    private final NatsQueueConfig config;
    private final AdaptiveQueueStateTracker tracker;
    private final List<QueueConsumerHandle> consumerHandles;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public FairRoundRobinDispatcher(NatsQueueConfig config, JetStream jetStream, AdaptiveQueueStateTracker tracker) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.tracker = Objects.requireNonNull(tracker, "tracker must not be null");

        List<String> queueNames = config.queueNames();
        List<QueueConsumerHandle> handles = new ArrayList<>(queueNames.size());

        for (String queueName : queueNames) {
            String subject = config.subjectForQueue(queueName);
            handles.add(new QueueConsumerHandle(config.streamName(), queueName, subject, jetStream));
        }

        this.consumerHandles = Collections.unmodifiableList(handles);
        log.info("Initialized FairRoundRobinDispatcher with {} consumer handles", handles.size());
    }

    /**
     * Dequeues the next message using fair round-robin scheduling across active queues.
     * Guarantees fair interleaved turns across hot and warm queues without starvation,
     * while skipping empty queues with zero latency penalty.
     *
     * @param timeout Maximum duration to wait.
     * @return Next QueueMessage, or null if no message received before timeout.
     * @throws InterruptedException if thread is interrupted.
     */
    public QueueMessage dequeueFair(Duration timeout) throws InterruptedException {
        if (closed.get()) {
            throw new IllegalStateException("Dispatcher is closed");
        }

        long deadlineNanos = System.nanoTime() + timeout.toNanos();

        while (!closed.get()) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                return null;
            }

            int queueIndex = tracker.getNextEligibleQueueIndex(Duration.ofNanos(remainingNanos));
            if (queueIndex < 0) {
                return null; // Timed out waiting for an eligible queue
            }

            QueueConsumerHandle handle = consumerHandles.get(queueIndex);
            Duration pullTimeout = config.pullTimeout();

            QueueMessage message = handle.fetchNext(pullTimeout);
            if (message != null) {
                tracker.recordHit(queueIndex);
                return message;
            } else {
                tracker.recordMiss(queueIndex);
            }
        }

        return null;
    }

    /**
     * Dequeues up to maxBatchSize messages across active queues in fair round-robin order.
     */
    public List<QueueMessage> dequeueFairBatch(int maxBatchSize, Duration timeout) throws InterruptedException {
        List<QueueMessage> batch = new ArrayList<>(maxBatchSize);
        long deadlineNanos = System.nanoTime() + timeout.toNanos();

        while (batch.size() < maxBatchSize) {
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                break;
            }

            QueueMessage msg = dequeueFair(Duration.ofNanos(remainingNanos));
            if (msg == null) {
                break;
            }
            batch.add(msg);
        }

        return batch;
    }

    public AdaptiveQueueStateTracker getTracker() {
        return tracker;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            log.info("Closing FairRoundRobinDispatcher consumer handles...");
            for (QueueConsumerHandle handle : consumerHandles) {
                handle.close();
            }
        }
    }
}
