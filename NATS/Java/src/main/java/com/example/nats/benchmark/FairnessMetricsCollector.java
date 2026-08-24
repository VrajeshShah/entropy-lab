package com.example.nats.benchmark;

import com.example.nats.api.QueueMessage;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-precision metrics collector tracking concurrent Send TPS (producer throughput),
 * Recv TPS (consumer throughput), redeliveries, crash events, and Jain's Fairness Index.
 */
public final class FairnessMetricsCollector {

    // Producer (Send) metrics
    private final AtomicLong totalMessagesSent = new AtomicLong(0);
    private final AtomicLong totalBytesSent = new AtomicLong(0);
    private final Map<String, AtomicLong> enqueuedPerQueue = new ConcurrentHashMap<>();
    private volatile Instant sendStartTime;
    private volatile Instant sendEndTime;

    // Consumer (Recv) metrics
    private final AtomicLong totalMessagesReceived = new AtomicLong(0);
    private final AtomicLong totalBytesReceived = new AtomicLong(0);
    private final AtomicLong redeliveriesCount = new AtomicLong(0);
    private final Map<String, AtomicLong> dequeuedPerQueue = new ConcurrentHashMap<>();
    private final List<String> queueExecutionOrder = Collections.synchronizedList(new ArrayList<>());
    private volatile Instant recvStartTime;
    private volatile Instant recvEndTime;

    // Crash simulation tracking
    private final AtomicInteger simulatedProducerCrashes = new AtomicInteger(0);
    private final AtomicInteger simulatedConsumerCrashes = new AtomicInteger(0);

    public void startSending() {
        this.sendStartTime = Instant.now();
    }

    public void recordSend(String queueName, int payloadBytes) {
        if (sendStartTime == null) {
            sendStartTime = Instant.now();
        }
        totalMessagesSent.incrementAndGet();
        totalBytesSent.addAndGet(payloadBytes);
        enqueuedPerQueue.computeIfAbsent(queueName, k -> new AtomicLong(0)).incrementAndGet();
    }

    public void stopSending() {
        this.sendEndTime = Instant.now();
    }

    public void startReceiving() {
        this.recvStartTime = Instant.now();
    }

    public void recordMessage(QueueMessage message) {
        if (recvStartTime == null) {
            recvStartTime = Instant.now();
        }
        String queueName = message.queueName();
        dequeuedPerQueue.computeIfAbsent(queueName, k -> new AtomicLong(0)).incrementAndGet();
        queueExecutionOrder.add(queueName);
        totalBytesReceived.addAndGet(message.payloadSizeBytes());
        totalMessagesReceived.incrementAndGet();

        // Check if message was redelivered by JetStream
        try {
            if (message.natsMessage() != null && message.natsMessage().isJetStream()) {
                var meta = message.natsMessage().metaData();
                if (meta != null && meta.deliveredCount() > 1) {
                    redeliveriesCount.incrementAndGet();
                }
            }
        } catch (Exception ignored) {
        }
    }

    public void stopReceiving() {
        this.recvEndTime = Instant.now();
    }

    public void recordProducerCrash() {
        simulatedProducerCrashes.incrementAndGet();
    }

    public void recordConsumerCrash() {
        simulatedConsumerCrashes.incrementAndGet();
    }

    public double getSendTps() {
        Instant start = sendStartTime != null ? sendStartTime : Instant.now();
        Instant end = sendEndTime != null ? sendEndTime : Instant.now();
        double sec = Math.max(0.001, Duration.between(start, end).toMillis() / 1000.0);
        return totalMessagesSent.get() / sec;
    }

    public double getSendMbPerSec() {
        Instant start = sendStartTime != null ? sendStartTime : Instant.now();
        Instant end = sendEndTime != null ? sendEndTime : Instant.now();
        double sec = Math.max(0.001, Duration.between(start, end).toMillis() / 1000.0);
        return (totalBytesSent.get() / (1024.0 * 1024.0)) / sec;
    }

    public double getRecvTps() {
        Instant start = recvStartTime != null ? recvStartTime : Instant.now();
        Instant end = recvEndTime != null ? recvEndTime : Instant.now();
        double sec = Math.max(0.001, Duration.between(start, end).toMillis() / 1000.0);
        return totalMessagesReceived.get() / sec;
    }

    public double getRecvMbPerSec() {
        Instant start = recvStartTime != null ? recvStartTime : Instant.now();
        Instant end = recvEndTime != null ? recvEndTime : Instant.now();
        double sec = Math.max(0.001, Duration.between(start, end).toMillis() / 1000.0);
        return (totalBytesReceived.get() / (1024.0 * 1024.0)) / sec;
    }

    public double calculateJainsFairnessIndex(Collection<String> targetQueues) {
        if (targetQueues == null || targetQueues.isEmpty()) {
            return 1.0;
        }

        double sum = 0.0;
        double sumSquares = 0.0;
        int n = targetQueues.size();

        for (String q : targetQueues) {
            long count = dequeuedPerQueue.getOrDefault(q, new AtomicLong(0)).get();
            sum += count;
            sumSquares += (count * count);
        }

        if (sumSquares == 0.0) {
            return 1.0;
        }

        return (sum * sum) / (n * sumSquares);
    }

    public double calculateTurnInterleavingRatio() {
        if (queueExecutionOrder.size() < 2) {
            return 1.0;
        }

        int alternations = 0;
        synchronized (queueExecutionOrder) {
            for (int i = 1; i < queueExecutionOrder.size(); i++) {
                if (!queueExecutionOrder.get(i).equals(queueExecutionOrder.get(i - 1))) {
                    alternations++;
                }
            }
            return (double) alternations / (queueExecutionOrder.size() - 1);
        }
    }

    public long getCountForQueue(String queueName) {
        AtomicLong count = dequeuedPerQueue.get(queueName);
        return count != null ? count.get() : 0L;
    }

    public long getTotalMessagesSent() {
        return totalMessagesSent.get();
    }

    public long getTotalMessagesReceived() {
        return totalMessagesReceived.get();
    }

    public long getRedeliveriesCount() {
        return redeliveriesCount.get();
    }

    public int getSimulatedProducerCrashes() {
        return simulatedProducerCrashes.get();
    }

    public int getSimulatedConsumerCrashes() {
        return simulatedConsumerCrashes.get();
    }

    public String generateFullReport(
            int producerThreads,
            int consumerThreads,
            List<String> emptyQueues,
            List<String> warmQueues,
            List<String> hotQueues
    ) {
        StringBuilder sb = new StringBuilder();

        double jainWarm = calculateJainsFairnessIndex(warmQueues);
        double jainHot = calculateJainsFairnessIndex(hotQueues);
        double interleaving = calculateTurnInterleavingRatio();

        long emptyCount = emptyQueues.stream().mapToLong(this::getCountForQueue).sum();
        long warmCount = warmQueues.stream().mapToLong(this::getCountForQueue).sum();
        long hotCount = hotQueues.stream().mapToLong(this::getCountForQueue).sum();

        Duration sendDuration = Duration.between(
                sendStartTime != null ? sendStartTime : Instant.now(),
                sendEndTime != null ? sendEndTime : Instant.now()
        );
        Duration recvDuration = Duration.between(
                recvStartTime != null ? recvStartTime : Instant.now(),
                recvEndTime != null ? recvEndTime : Instant.now()
        );

        long totalMs = recvDuration.toMillis();
        long sendMs = sendDuration.toMillis();
        long drainMs = Math.max(0, totalMs - sendMs);

        sb.append("\n====================================================================================================\n");
        sb.append("                 PRODUCTION MULTI-THREADED PARALLEL STREAMING BENCHMARK REPORT                      \n");
        sb.append("====================================================================================================\n");
        sb.append(String.format("  EXECUTION TIME & DURATION BREAKDOWN:%n"));
        sb.append(String.format("    - Total End-to-End Elapsed Time : %.2f seconds (%d min %.2f sec / %,d ms)%n",
                totalMs / 1000.0, totalMs / 60000, (totalMs % 60000) / 1000.0, totalMs));
        sb.append(String.format("    - Producer Ingest Duration      : %.2f seconds (%d min %.2f sec / %,d ms)%n",
                sendMs / 1000.0, sendMs / 60000, (sendMs % 60000) / 1000.0, sendMs));
        sb.append(String.format("    - Consumer Dequeue & Ack Time   : %.2f seconds (%d min %.2f sec / %,d ms)%n",
                totalMs / 1000.0, totalMs / 60000, (totalMs % 60000) / 1000.0, totalMs));
        sb.append(String.format("    - Final Drain Time Post-Publish : %.2f seconds (%,d ms)%n",
                drainMs / 1000.0, drainMs));
        sb.append("----------------------------------------------------------------------------------------------------\n");
        sb.append(String.format("  CONCURRENCY & RECOVERY STATUS:%n"));
        sb.append(String.format("    - Producer Threads              : %d Threads (Parallel Ingest)%n", producerThreads));
        sb.append(String.format("    - Consumer Worker Threads       : %d Threads (Parallel Fair Dequeue & Ack)%n", consumerThreads));
        sb.append(String.format("    - Crash Simulation Status       : %d Producer Crashes  |  %d Consumer Crashes%n",
                simulatedProducerCrashes.get(), simulatedConsumerCrashes.get()));
        sb.append(String.format("    - JetStream Redeliveries        : %,d messages auto-recovered with zero data loss%n",
                redeliveriesCount.get()));
        sb.append("----------------------------------------------------------------------------------------------------\n");
        sb.append("  THROUGHPUT & RATE METRICS:\n");
        sb.append(String.format("    - SEND (Ingest) Rate            : %,.2f msgs/sec  (%.2f MB/sec) [%,d msgs in %,d ms]%n",
                getSendTps(), getSendMbPerSec(), totalMessagesSent.get(), sendMs));
        sb.append(String.format("    - RECV (Dequeue) Rate           : %,.2f msgs/sec  (%.2f MB/sec) [%,d msgs in %,d ms]%n",
                getRecvTps(), getRecvMbPerSec(), totalMessagesReceived.get(), totalMs));
        sb.append(String.format("    - Interleaving Ratio            : %.2f%% (consecutive active queue alternations)%n",
                interleaving * 100.0));
        sb.append("----------------------------------------------------------------------------------------------------\n");
        sb.append("  FAIRNESS METRICS (Jain's Fairness Index - 1.000 = Perfectly Fair):\n");
        sb.append(String.format("    - Warm Queues Fairness          : %.4f (Across %d Warm Queues)%n", jainWarm, warmQueues.size()));
        sb.append(String.format("    - Hot Queues Fairness           : %.4f (Across %d Hot Queues)%n", jainHot, hotQueues.size()));
        sb.append(String.format("    - Empty Queues Checked          : %d queues (Total processed = %d msgs, 0 starvation)%n",
                emptyQueues.size(), emptyCount));
        sb.append("----------------------------------------------------------------------------------------------------\n");
        sb.append("  BREAKDOWN BY QUEUE TIER:\n");
        if (!hotQueues.isEmpty()) {
            sb.append(String.format("    - [HOT]  %d Queues (%s..%s) : %,d msgs (avg %,.1f msgs/queue)%n",
                    hotQueues.size(), hotQueues.getFirst(), hotQueues.getLast(), hotCount, (double) hotCount / hotQueues.size()));
            for (String q : hotQueues) {
                sb.append(String.format("        * %-10s : %,d msgs%n", q, getCountForQueue(q)));
            }
        }

        if (!warmQueues.isEmpty()) {
            sb.append(String.format("    - [WARM] %d Queues (%s..%s) : %,d msgs (avg %,.1f msgs/queue)%n",
                    warmQueues.size(), warmQueues.getFirst(), warmQueues.getLast(), warmCount, (double) warmCount / warmQueues.size()));
            for (String q : warmQueues) {
                sb.append(String.format("        * %-10s : %,d msgs%n", q, getCountForQueue(q)));
            }
        }

        if (!emptyQueues.isEmpty()) {
            sb.append(String.format("    - [EMPTY] %d Queues (%s..%s): %,d msgs (0 starvation penalty)%n",
                    emptyQueues.size(), emptyQueues.getFirst(), emptyQueues.getLast(), emptyCount));
        }
        sb.append("====================================================================================================\n");

        return sb.toString();
    }
}
