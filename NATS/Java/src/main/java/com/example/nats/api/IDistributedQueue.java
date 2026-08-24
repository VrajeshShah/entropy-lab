package com.example.nats.api;

import io.nats.client.api.PublishAck;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Distributed Queue interface managing 100 persistent queues backed by
 * a single NATS JetStream stream with durable consumers (where queueName == consumerName)
 * and fair round-robin dispatching.
 */
public interface IDistributedQueue extends AutoCloseable {

    /**
     * Synchronously enqueues a binary payload to the designated queue.
     *
     * @param queueName Target queue name.
     * @param payload   Message byte payload (e.g. 10KB message).
     * @return JetStream PublishAck confirming persistent storage.
     */
    PublishAck enqueue(String queueName, byte[] payload);

    /**
     * Synchronously enqueues a binary payload with custom headers to the designated queue.
     *
     * @param queueName Target queue name.
     * @param payload   Message byte payload.
     * @param headers   Custom metadata headers.
     * @return JetStream PublishAck confirming persistent storage.
     */
    PublishAck enqueue(String queueName, byte[] payload, Map<String, String> headers);

    /**
     * Enqueues a message with an explicit message ID for deduplication and idempotent publishing.
     * If a message with the same messageId is published within the stream's duplicateWindow,
     * NATS JetStream will acknowledge it with ack.isDuplicate() == true and will NOT store a duplicate.
     *
     * @param queueName Target queue name.
     * @param messageId Unique deduplication ID (e.g. UUID, transaction ID).
     * @param payload   Message byte payload.
     * @return JetStream PublishAck (check ack.isDuplicate()).
     */
    PublishAck enqueueWithId(String queueName, String messageId, byte[] payload);

    /**
     * Enqueues a message with an explicit message ID and headers for deduplication.
     */
    PublishAck enqueueWithId(String queueName, String messageId, byte[] payload, Map<String, String> headers);

    /**
     * Asynchronously enqueues a message with an explicit message ID for deduplication.
     */
    CompletableFuture<PublishAck> enqueueWithIdAsync(String queueName, String messageId, byte[] payload);

    /**
     * Asynchronously enqueues a message with an explicit message ID and headers for deduplication.
     */
    CompletableFuture<PublishAck> enqueueWithIdAsync(String queueName, String messageId, byte[] payload, Map<String, String> headers);

    /**
     * Sends an unprocessable / poison-pill message to the Dead Letter Queue (DLQ).
     * Attaches diagnostic headers (failure reason, attempt count, original queue, timestamp)
     * and terminates/acks the original message on the main queue to prevent queue blockage.
     *
     * @param message The failed message to divert to DLQ.
     * @param failureReason Detailed explanation of why the message failed processing.
     * @return PublishAck confirming DLQ persistence.
     */
    PublishAck sendToDlq(QueueMessage message, String failureReason);

    /**
     * Polls the next message from the Dead Letter Queue (DLQ) for inspection or reprocessing.
     *
     * @param queueName The original queue name whose DLQ to poll.
     * @param timeout Maximum duration to wait.
     * @return The dead-lettered message, or null if DLQ is empty.
     */
    QueueMessage dequeueDlq(String queueName, Duration timeout) throws InterruptedException;

    /**
     * Asynchronously enqueues a binary payload to the designated queue.
     *
     * @param queueName Target queue name.
     * @param payload   Message byte payload.
     * @return CompletableFuture containing the PublishAck.
     */
    CompletableFuture<PublishAck> enqueueAsync(String queueName, byte[] payload);

    /**
     * Asynchronously enqueues a binary payload with custom headers to the designated queue.
     *
     * @param queueName Target queue name.
     * @param payload   Message byte payload.
     * @param headers   Custom metadata headers.
     * @return CompletableFuture containing the PublishAck.
     */
    CompletableFuture<PublishAck> enqueueAsync(String queueName, byte[] payload, Map<String, String> headers);

    /**
     * Synchronously enqueues a message with scheduled delivery (broker-side delay).
     * The NATS JetStream broker will hold the message and only make it available to consumers
     * after the specified delay has elapsed.
     *
     * @param queueName Target queue name.
     * @param payload   Message byte payload.
     * @param delay     Duration to hold/delay message delivery at broker end.
     * @return JetStream PublishAck.
     */
    PublishAck enqueueDelayed(String queueName, byte[] payload, Duration delay);

    /**
     * Asynchronously enqueues a message with scheduled delivery (broker-side delay).
     *
     * @param queueName Target queue name.
     * @param payload   Message byte payload.
     * @param delay     Duration to hold/delay message delivery at broker end.
     * @return CompletableFuture containing the PublishAck.
     */
    CompletableFuture<PublishAck> enqueueDelayedAsync(String queueName, byte[] payload, Duration delay);

    /**
     * Polls the next message across all 100 registered queues using Fair Round-Robin scheduling.
     * Guarantees fair interleaved turns between active queues (warm/hot) without starvation,
     * while dynamically skipping empty/dormant queues.
     *
     * @param timeout Maximum duration to wait for a message across queues.
     * @return The next QueueMessage or null if no message is available within the timeout.
     * @throws InterruptedException if interrupted while waiting.
     */
    QueueMessage dequeueFair(Duration timeout) throws InterruptedException;

    /**
     * Dequeues a batch of messages using fair round-robin scheduling across active queues.
     *
     * @param maxBatchSize Maximum number of messages to retrieve.
     * @param timeout      Maximum total duration to wait.
     * @return List of dequeued messages.
     * @throws InterruptedException if interrupted while waiting.
     */
    List<QueueMessage> dequeueFairBatch(int maxBatchSize, Duration timeout) throws InterruptedException;

    /**
     * Explicitly acknowledges message consumption to NATS JetStream.
     *
     * @param message The message to acknowledge.
     */
    void ack(QueueMessage message);

    /**
     * Negatively acknowledges message consumption to request redelivery.
     *
     * @param message The message to negatively acknowledge.
     */
    void nak(QueueMessage message);

    /**
     * Negatively acknowledges message consumption with a custom redelivery delay.
     *
     * @param message The message to negatively acknowledge.
     * @param delay   Duration before redelivery.
     */
    void nak(QueueMessage message, Duration delay);

    /**
     * Terminates message to prevent further redelivery attempts.
     *
     * @param message The message to terminate.
     */
    void term(QueueMessage message);

    /**
     * Retrieves runtime statistics for a specific queue.
     *
     * @param queueName The queue name.
     * @return Optional containing QueueStats if registered.
     */
    Optional<QueueStats> getQueueStats(String queueName);

    /**
     * Retrieves runtime statistics for all registered queues.
     *
     * @return Map of queue names to their respective QueueStats.
     */
    Map<String, QueueStats> getAllQueueStats();

    /**
     * Returns an unmodifiable list of all registered queue names.
     *
     * @return List of queue names.
     */
    List<String> getRegisteredQueues();

    /**
     * Checks if a queue is actively receiving or delivering messages.
     *
     * @param queueName The queue name.
     * @return true if active, false if empty/dormant.
     */
    boolean isQueueActive(String queueName);

    /**
     * Closes connections and releases all resources.
     */
    @Override
    void close();
}
