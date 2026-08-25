package com.example.nats.core;

import com.example.nats.api.QueueMessage;
import io.nats.client.JetStream;
import io.nats.client.JetStreamSubscription;
import io.nats.client.Message;
import io.nats.client.PullSubscribeOptions;
import io.nats.client.impl.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Encapsulates the JNATS JetStream Pull Subscription for a durable consumer.
 * In this design, queueName == durableName.
 */
public final class QueueConsumerHandle implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(QueueConsumerHandle.class);

    private final String streamName;
    private final String queueName;
    private final String subject;
    private final JetStream jetStream;
    private final JetStreamSubscription subscription;

    public QueueConsumerHandle(String streamName, String queueName, String subject, JetStream jetStream) {
        this.streamName = Objects.requireNonNull(streamName, "streamName must not be null");
        this.queueName = Objects.requireNonNull(queueName, "queueName must not be null");
        this.subject = Objects.requireNonNull(subject, "subject must not be null");
        this.jetStream = Objects.requireNonNull(jetStream, "jetStream must not be null");

        String durableName = queueName.replace('.', '_');
        try {
            PullSubscribeOptions pullOptions = PullSubscribeOptions.builder()
                    .stream(streamName)
                    .durable(durableName)
                    .bind(true)
                    .build();

            this.subscription = jetStream.subscribe(subject, pullOptions);
            log.debug("Bound pull subscription for durable consumer '{}' (queue '{}') in stream '{}' on subject '{}'",
                    durableName, queueName, streamName, subject);
        } catch (Exception e) {
            throw new RuntimeException("Failed to bind pull subscription for queue " + queueName + " in stream " + streamName, e);
        }
    }

    /**
     * Attempts to fetch the next message with a short non-blocking / micro-timeout.
     *
     * @param timeout Duration to wait for next message.
     * @return QueueMessage if available, or null if no message.
     * @throws InterruptedException if interrupted while waiting.
     */
    public QueueMessage fetchNext(Duration timeout) throws InterruptedException {
        try {
            Message natsMsg = subscription.nextMessage(Duration.ofMillis(1));
            while (natsMsg != null && natsMsg.isStatusMessage()) {
                natsMsg = subscription.nextMessage(Duration.ofMillis(1));
            }

            if (natsMsg == null) {
                subscription.pullNoWait(50);
                natsMsg = subscription.nextMessage(Duration.ofMillis(2));
                while (natsMsg != null && natsMsg.isStatusMessage()) {
                    natsMsg = subscription.nextMessage(Duration.ofMillis(1));
                }
            }

            if (natsMsg == null || natsMsg.isStatusMessage()) {
                return null;
            }

            // Extract metadata if available
            long seq = 0;
            Instant ts = Instant.now();
            try {
                if (natsMsg.isJetStream()) {
                    var meta = natsMsg.metaData();
                    if (meta != null) {
                        seq = meta.streamSequence();
                        ts = meta.timestamp().toInstant();
                    }
                }
            } catch (Exception ignored) {
            }

            // Extract headers
            Map<String, String> headersMap = new HashMap<>();
            Headers headers = natsMsg.getHeaders();
            if (headers != null) {
                for (String key : headers.keySet()) {
                    headersMap.put(key, headers.getFirst(key));
                }
            }

            String msgId = headersMap.getOrDefault("Nats-Msg-Id", String.valueOf(seq));

            return new QueueMessage(
                    queueName,
                    msgId,
                    natsMsg.getData(),
                    headersMap,
                    seq,
                    ts,
                    natsMsg
            );
        } catch (IllegalStateException e) {
            // Subscription closed or connection dropped
            log.warn("Subscription for {} encountered IllegalStateException: {}", queueName, e.getMessage());
            return null;
        }
    }

    public String getQueueName() {
        return queueName;
    }

    public String getSubject() {
        return subject;
    }

    @Override
    public void close() {
        try {
            if (subscription != null && subscription.isActive()) {
                subscription.unsubscribe();
            }
        } catch (Exception e) {
            log.trace("Error closing subscription for {}: {}", queueName, e.getMessage());
        }
    }
}
