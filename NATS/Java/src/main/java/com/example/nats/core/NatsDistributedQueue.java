package com.example.nats.core;

import com.example.nats.api.IDistributedQueue;
import com.example.nats.api.QueueMessage;
import com.example.nats.api.QueueStats;
import com.example.nats.config.NatsQueueConfig;
import io.nats.client.JetStream;
import io.nats.client.JetStreamSubscription;
import io.nats.client.PullSubscribeOptions;
import io.nats.client.api.PublishAck;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Production-ready implementation of IDistributedQueue using NATS JetStream.
 * Coordinates 100 persistent queues on a single stream with durable consumers (queueName == consumerName)
 * and fair round-robin scheduling.
 */
public final class NatsDistributedQueue implements IDistributedQueue {

    private static final Logger log = LoggerFactory.getLogger(NatsDistributedQueue.class);

    private final NatsQueueConfig config;
    private final StreamManager streamManager;
    private final JetStream jetStream;
    private final AdaptiveQueueStateTracker tracker;
    private final FairRoundRobinDispatcher dispatcher;
    private final ExecutorService virtualThreadExecutor;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public NatsDistributedQueue(NatsQueueConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.streamManager = new StreamManager(config);
        this.streamManager.initialize();

        this.jetStream = streamManager.getJetStream();
        this.tracker = new AdaptiveQueueStateTracker(config);
        this.dispatcher = new FairRoundRobinDispatcher(config, jetStream, tracker);
        this.virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();

        log.info("Initialized NatsDistributedQueue with 100 queues on single stream '{}'", config.streamName());
    }

    public NatsDistributedQueue(NatsQueueConfig config, StreamManager streamManager) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.streamManager = Objects.requireNonNull(streamManager, "streamManager must not be null");
        this.streamManager.initialize();

        this.jetStream = streamManager.getJetStream();
        this.tracker = new AdaptiveQueueStateTracker(config);
        this.dispatcher = new FairRoundRobinDispatcher(config, jetStream, tracker);
        this.virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();

        log.info("Initialized NatsDistributedQueue with custom StreamManager");
    }

    @Override
    public PublishAck enqueue(String queueName, byte[] payload) {
        return enqueue(queueName, payload, null);
    }

    @Override
    public PublishAck enqueue(String queueName, byte[] payload, Map<String, String> headers) {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName must not be null");
        Objects.requireNonNull(payload, "payload must not be null");

        String subject = config.subjectForQueue(queueName);
        try {
            PublishAck ack;
            if (headers != null && !headers.isEmpty()) {
                Headers natsHeaders = new Headers();
                headers.forEach(natsHeaders::add);
                io.nats.client.Message msg = NatsMessage.builder()
                        .subject(subject)
                        .headers(natsHeaders)
                        .data(payload)
                        .build();
                ack = jetStream.publish(msg);
            } else {
                ack = jetStream.publish(subject, payload);
            }

            tracker.notifyEnqueued(queueName);
            return ack;
        } catch (Exception e) {
            throw new RuntimeException("Failed to enqueue message to " + queueName, e);
        }
    }

    @Override
    public PublishAck enqueueWithId(String queueName, String messageId, byte[] payload) {
        return enqueueWithId(queueName, messageId, payload, null);
    }

    @Override
    public PublishAck enqueueWithId(String queueName, String messageId, byte[] payload, Map<String, String> headers) {
        try {
            return enqueueWithIdAsync(queueName, messageId, payload, headers).join();
        } catch (Exception e) {
            throw new RuntimeException("Failed to enqueue message with ID " + messageId + " to " + queueName, e);
        }
    }

    @Override
    public CompletableFuture<PublishAck> enqueueWithIdAsync(String queueName, String messageId, byte[] payload) {
        return enqueueWithIdAsync(queueName, messageId, payload, null);
    }

    @Override
    public CompletableFuture<PublishAck> enqueueWithIdAsync(String queueName, String messageId, byte[] payload, Map<String, String> headers) {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName must not be null");
        Objects.requireNonNull(messageId, "messageId must not be null");
        Objects.requireNonNull(payload, "payload must not be null");

        String subject = config.subjectForQueue(queueName);
        Headers natsHeaders = new Headers();
        if (headers != null) {
            headers.forEach(natsHeaders::add);
        }
        natsHeaders.add("Nats-Msg-Id", messageId);

        io.nats.client.Message msg = NatsMessage.builder()
                .subject(subject)
                .headers(natsHeaders)
                .data(payload)
                .build();

        return jetStream.publishAsync(msg).whenComplete((ack, ex) -> {
            if (ex == null && ack != null && !ack.isDuplicate()) {
                tracker.notifyEnqueued(queueName);
            }
        });
    }

    @Override
    public PublishAck enqueueDelayed(String queueName, byte[] payload, Duration delay) {
        try {
            return enqueueDelayedAsync(queueName, payload, delay).join();
        } catch (Exception e) {
            throw new RuntimeException("Failed to enqueue delayed message to " + queueName, e);
        }
    }

    @Override
    public CompletableFuture<PublishAck> enqueueDelayedAsync(String queueName, byte[] payload, Duration delay) {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName must not be null");
        Objects.requireNonNull(payload, "payload must not be null");
        Objects.requireNonNull(delay, "delay must not be null");

        String targetSubject = config.subjectForQueue(queueName);
        String scheduleSubject = config.subjectPrefix() + "schedule." + queueName;

        Instant targetInstant = Instant.now().plus(delay);
        String atTimestamp = java.time.format.DateTimeFormatter.ISO_INSTANT.format(targetInstant);

        Headers headers = new Headers();
        headers.add("Nats-Schedule", "@at " + atTimestamp);
        headers.add("Nats-Schedule-Target", targetSubject);
        headers.add("X-Published-Timestamp-Epoch-Ms", String.valueOf(System.currentTimeMillis()));
        headers.add("X-Scheduled-Delay-Sec", String.valueOf(delay.toSeconds()));

        io.nats.client.Message msg = NatsMessage.builder()
                .subject(scheduleSubject)
                .headers(headers)
                .data(payload)
                .build();

        return jetStream.publishAsync(msg);
    }

    @Override
    public CompletableFuture<PublishAck> enqueueAsync(String queueName, byte[] payload) {
        return enqueueAsync(queueName, payload, null);
    }

    @Override
    public CompletableFuture<PublishAck> enqueueAsync(String queueName, byte[] payload, Map<String, String> headers) {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName must not be null");
        Objects.requireNonNull(payload, "payload must not be null");

        String subject = config.subjectForQueue(queueName);
        try {
            io.nats.client.Message msg;
            if (headers != null && !headers.isEmpty()) {
                Headers natsHeaders = new Headers();
                headers.forEach(natsHeaders::add);
                msg = NatsMessage.builder()
                        .subject(subject)
                        .headers(natsHeaders)
                        .data(payload)
                        .build();
            } else {
                msg = NatsMessage.builder()
                        .subject(subject)
                        .data(payload)
                        .build();
            }

            CompletableFuture<PublishAck> future = jetStream.publishAsync(msg);
            future.thenAccept(ack -> tracker.notifyEnqueued(queueName));
            return future;
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public QueueMessage dequeueFair(Duration timeout) throws InterruptedException {
        ensureOpen();
        return dispatcher.dequeueFair(timeout);
    }

    @Override
    public List<QueueMessage> dequeueFairBatch(int maxBatchSize, Duration timeout) throws InterruptedException {
        ensureOpen();
        return dispatcher.dequeueFairBatch(maxBatchSize, timeout);
    }

    @Override
    public void ack(QueueMessage message) {
        if (message != null) {
            message.ack();
            tracker.recordAck(message.queueName());
        }
    }

    @Override
    public void nak(QueueMessage message) {
        if (message != null) {
            message.nak();
            tracker.recordNak(message.queueName());
            tracker.notifyEnqueued(message.queueName());
        }
    }

    @Override
    public void nak(QueueMessage message, Duration delay) {
        if (message != null) {
            message.nak(delay);
            tracker.recordNak(message.queueName());
            tracker.notifyEnqueued(message.queueName());
        }
    }

    @Override
    public void term(QueueMessage message) {
        if (message != null) {
            message.term();
        }
    }

    @Override
    public PublishAck sendToDlq(QueueMessage message, String failureReason) {
        ensureOpen();
        Objects.requireNonNull(message, "message must not be null");
        String dlqSubject = config.subjectForDlq(message.queueName());

        Headers headers = new Headers();
        if (message.headers() != null) {
            message.headers().forEach(headers::add);
        }
        headers.add("X-Original-Queue", message.queueName());
        headers.add("X-Original-Sequence", String.valueOf(message.sequence()));
        headers.add("X-Failure-Reason", failureReason != null ? failureReason : "Unspecified failure");
        headers.add("X-Failed-At-Epoch-Ms", String.valueOf(System.currentTimeMillis()));

        long deliveredCount = 1;
        if (message.natsMessage() != null && message.natsMessage().isJetStream()) {
            try {
                deliveredCount = message.natsMessage().metaData().deliveredCount();
            } catch (Exception ignored) {
            }
        }
        headers.add("X-Delivery-Attempts", String.valueOf(deliveredCount));

        io.nats.client.Message dlqMsg = NatsMessage.builder()
                .subject(dlqSubject)
                .headers(headers)
                .data(message.data())
                .build();

        try {
            PublishAck ack = jetStream.publish(dlqMsg);
            term(message);
            log.info("Diverted poison message from '{}' (seq {}) to DLQ '{}' [Reason: {}]",
                    message.queueName(), message.sequence(), dlqSubject, failureReason);
            return ack;
        } catch (Exception e) {
            throw new RuntimeException("Failed to divert message to DLQ: " + dlqSubject, e);
        }
    }

    @Override
    public QueueMessage dequeueDlq(String queueName, Duration timeout) throws InterruptedException {
        ensureOpen();
        Objects.requireNonNull(queueName, "queueName must not be null");
        String dlqSubject = config.subjectForDlq(queueName);

        try {
            PullSubscribeOptions pullOptions = PullSubscribeOptions.builder()
                    .stream(config.streamName())
                    .build();
            JetStreamSubscription sub = jetStream.subscribe(dlqSubject, pullOptions);
            List<io.nats.client.Message> msgs = sub.fetch(1, timeout != null ? timeout : Duration.ofMillis(500));
            if (msgs != null && !msgs.isEmpty()) {
                io.nats.client.Message natsMsg = msgs.getFirst();
                if (!natsMsg.isStatusMessage()) {
                    natsMsg.ack();
                    return QueueMessage.fromNatsMessage(natsMsg, queueName);
                }
            }
            return null;
        } catch (Exception e) {
            log.debug("No DLQ message available on {}", dlqSubject);
            return null;
        }
    }

    @Override
    public Optional<QueueStats> getQueueStats(String queueName) {
        return tracker.getQueueStats(queueName);
    }

    @Override
    public Map<String, QueueStats> getAllQueueStats() {
        return tracker.getAllQueueStats();
    }

    @Override
    public List<String> getRegisteredQueues() {
        return tracker.getQueueNames();
    }

    @Override
    public boolean isQueueActive(String queueName) {
        return tracker.isQueueActive(queueName);
    }

    public StreamManager getStreamManager() {
        return streamManager;
    }

    public AdaptiveQueueStateTracker getTracker() {
        return tracker;
    }

    public NatsQueueConfig getConfig() {
        return config;
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("NatsDistributedQueue is closed");
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            log.info("Closing NatsDistributedQueue...");
            try {
                dispatcher.close();
            } catch (Exception e) {
                log.warn("Error closing dispatcher: {}", e.getMessage());
            }

            try {
                virtualThreadExecutor.shutdown();
            } catch (Exception e) {
                log.warn("Error shutting down virtual thread executor: {}", e.getMessage());
            }

            try {
                streamManager.close();
            } catch (Exception e) {
                log.warn("Error closing stream manager: {}", e.getMessage());
            }
            log.info("NatsDistributedQueue closed successfully");
        }
    }
}
