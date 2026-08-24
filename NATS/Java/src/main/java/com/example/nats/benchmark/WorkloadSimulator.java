package com.example.nats.benchmark;

import com.example.nats.api.IDistributedQueue;
import io.nats.client.api.PublishAck;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;

/**
 * Multi-Threaded Producer Workload Simulator:
 * Runs configurable producer threads (e.g. 8 producer threads) across 100 queues:
 * - 90 Empty Queues (queue_001 to queue_090): 0 messages
 * - 5 Warm Queues (queue_091 to queue_095): moderate volume (e.g. 2,000 msgs each)
 * - 5 Hot Queues (queue_096 to queue_100): high volume (e.g. 18,000 msgs each)
 * Total message size: 10KB (10,240 bytes) per message.
 * Supports concurrent background execution alongside consumer threads.
 */
public final class WorkloadSimulator {

    private static final Logger log = LoggerFactory.getLogger(WorkloadSimulator.class);

    private final IDistributedQueue queue;
    private final List<String> allQueues;
    private final List<String> emptyQueues;
    private final List<String> warmQueues;
    private final List<String> hotQueues;

    private final int warmMessagesPerQueue;
    private final int hotMessagesPerQueue;
    private final int producerThreads;
    private final boolean simulateProducerCrash;
    private final FairnessMetricsCollector metrics;

    public WorkloadSimulator(
            IDistributedQueue queue,
            int warmMessagesPerQueue,
            int hotMessagesPerQueue,
            int warmQueuesCount,
            int hotQueuesCount,
            int producerThreads,
            boolean simulateProducerCrash,
            FairnessMetricsCollector metrics
    ) {
        this.queue = Objects.requireNonNull(queue, "queue must not be null");
        this.metrics = Objects.requireNonNull(metrics, "metrics must not be null");
        this.allQueues = queue.getRegisteredQueues();
        int total = allQueues.size();

        int hotCount = Math.min(Math.max(0, hotQueuesCount), total);
        int warmCount = Math.min(Math.max(0, warmQueuesCount), total - hotCount);
        int emptyCount = Math.max(0, total - hotCount - warmCount);

        this.emptyQueues = Collections.unmodifiableList(allQueues.subList(0, emptyCount));
        this.warmQueues = Collections.unmodifiableList(allQueues.subList(emptyCount, emptyCount + warmCount));
        this.hotQueues = Collections.unmodifiableList(allQueues.subList(emptyCount + warmCount, total));

        this.warmMessagesPerQueue = warmMessagesPerQueue;
        this.hotMessagesPerQueue = hotMessagesPerQueue;
        this.producerThreads = Math.max(1, producerThreads);
        this.simulateProducerCrash = simulateProducerCrash;
    }

    public WorkloadSimulator(
            IDistributedQueue queue,
            int warmMessagesPerQueue,
            int hotMessagesPerQueue,
            int producerThreads,
            boolean simulateProducerCrash,
            FairnessMetricsCollector metrics
    ) {
        this(queue, warmMessagesPerQueue, hotMessagesPerQueue, 5, 5, producerThreads, simulateProducerCrash, metrics);
    }

    public long getTotalExpectedMessages() {
        return (long) warmQueues.size() * warmMessagesPerQueue + (long) hotQueues.size() * hotMessagesPerQueue;
    }

    /**
     * Starts concurrent workload publishing in the background on the given producer pool,
     * allowing producer threads and consumer threads to run simultaneously in parallel.
     */
    public CompletableFuture<Long> startAsyncWorkload(ExecutorService pool) {
        log.info("Launching {} Concurrent Producer Threads publishing 10KB payloads in parallel...", producerThreads);
        metrics.startSending();
        Instant start = Instant.now();

        List<QueueTask> tasks = new ArrayList<>();
        for (String wq : warmQueues) {
            tasks.add(new QueueTask(wq, warmMessagesPerQueue, false));
        }
        for (int i = 0; i < hotQueues.size(); i++) {
            String hq = hotQueues.get(i);
            boolean shouldCrash = simulateProducerCrash && (i == 0);
            tasks.add(new QueueTask(hq, hotMessagesPerQueue, shouldCrash));
        }

        return CompletableFuture.supplyAsync(() -> {
            List<Future<Long>> futures = new ArrayList<>();
            for (QueueTask task : tasks) {
                futures.add(pool.submit(() -> publishTask(task)));
            }

            long totalPublished = 0;
            for (Future<Long> future : futures) {
                try {
                    totalPublished += future.get();
                } catch (Exception e) {
                    log.warn("Producer task ended: {}", e.getMessage());
                }
            }

            metrics.stopSending();
            Duration elapsed = Duration.between(start, Instant.now());
            log.info("Producers completed: Enqueued {} msgs ({} MB) in {} ms | Average Send Rate: {} msgs/sec ({} MB/sec)",
                    totalPublished,
                    (totalPublished * PayloadGenerator.TARGET_PAYLOAD_SIZE) / (1024 * 1024),
                    elapsed.toMillis(),
                    String.format("%,.1f", metrics.getSendTps()),
                    String.format("%.2f", metrics.getSendMbPerSec()));

            return totalPublished;
        }, pool);
    }

    private long publishTask(QueueTask task) {
        long count = 0;
        int target = task.targetCount;
        int crashAt = task.shouldCrash ? target / 2 : -1;

        List<CompletableFuture<PublishAck>> inFlight = new ArrayList<>(250);

        for (long seq = 1; seq <= target; seq++) {
            if (crashAt > 0 && seq == crashAt) {
                metrics.recordProducerCrash();
                log.warn("💥 [SIMULATED PRODUCER CRASH] Producer for {} crashed unexpectedly after {} messages!",
                        task.queueName, crashAt);
                throw new RuntimeException("Simulated unexpected producer crash on queue " + task.queueName);
            }

            byte[] payload10Kb = PayloadGenerator.generate10KbPayload(task.queueName, seq);
            metrics.recordSend(task.queueName, payload10Kb.length);
            inFlight.add(queue.enqueueAsync(task.queueName, payload10Kb));
            count++;

            // Flush sliding window to maintain steady high-throughput pipelining
            if (inFlight.size() >= 250) {
                CompletableFuture.allOf(inFlight.toArray(new CompletableFuture[0])).join();
                inFlight.clear();
            }
        }

        if (!inFlight.isEmpty()) {
            CompletableFuture.allOf(inFlight.toArray(new CompletableFuture[0])).join();
            inFlight.clear();
        }

        return count;
    }

    private record QueueTask(String queueName, int targetCount, boolean shouldCrash) {}

    public List<String> getEmptyQueues() {
        return emptyQueues;
    }

    public List<String> getWarmQueues() {
        return warmQueues;
    }

    public List<String> getHotQueues() {
        return hotQueues;
    }
}
