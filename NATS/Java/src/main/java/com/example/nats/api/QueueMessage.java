package com.example.nats.api;

import io.nats.client.Message;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable representation of a dequeued message from NATS JetStream.
 *
 * @param queueName    The identifier of the queue (also matches the durable consumer name).
 * @param messageId    Unique identifier or sequence ID of the message.
 * @param data         The payload bytes (e.g. 10KB message).
 * @param headers      Metadata key-value headers.
 * @param sequence     JetStream stream sequence number.
 * @param timestamp    Timestamp when the message was published or ingested.
 * @param natsMessage  The underlying JNATS message handle for explicit ACK/NAK operations.
 */
public record QueueMessage(
        String queueName,
        String messageId,
        byte[] data,
        Map<String, String> headers,
        long sequence,
        Instant timestamp,
        Message natsMessage
) {
    public QueueMessage {
        Objects.requireNonNull(queueName, "queueName must not be null");
        Objects.requireNonNull(data, "data must not be null");
        headers = headers != null ? Collections.unmodifiableMap(headers) : Collections.emptyMap();
        timestamp = timestamp != null ? timestamp : Instant.now();
    }

    /**
     * @return The payload size in bytes.
     */
    public int payloadSizeBytes() {
        return data != null ? data.length : 0;
    }

    /**
     * Explicitly acknowledges the message to NATS JetStream.
     */
    public void ack() {
        if (natsMessage != null) {
            natsMessage.ack();
        }
    }

    /**
     * Negatively acknowledges the message to request immediate redelivery.
     */
    public void nak() {
        if (natsMessage != null) {
            natsMessage.nak();
        }
    }

    /**
     * Negatively acknowledges the message with a custom backoff delay.
     *
     * @param delay Duration before NATS attempts redelivery.
     */
    public void nak(Duration delay) {
        if (natsMessage != null) {
            if (delay != null && !delay.isNegative()) {
                natsMessage.nakWithDelay(delay);
            } else {
                natsMessage.nak();
            }
        }
    }

    /**
     * Terminates the message so it will not be redelivered.
     */
    public void term() {
        if (natsMessage != null) {
            natsMessage.term();
        }
    }

    /**
     * Indicates work is in progress to prevent premature redelivery timeout.
     */
    public void inProgress() {
        if (natsMessage != null) {
            natsMessage.inProgress();
        }
    }

    public static QueueMessage fromNatsMessage(Message natsMsg, String queueName) {
        if (natsMsg == null) {
            return null;
        }

        long seq = 0;
        Instant ts = Instant.now();
        if (natsMsg.isJetStream()) {
            try {
                seq = natsMsg.metaData().streamSequence();
                ts = natsMsg.metaData().timestamp().toInstant();
            } catch (Exception ignored) {
            }
        }

        java.util.Map<String, String> headersMap = new java.util.HashMap<>();
        io.nats.client.impl.Headers headers = natsMsg.getHeaders();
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
    }
}
