package com.example.nats.benchmark;

import com.example.nats.api.IDistributedQueue;
import com.example.nats.api.QueueMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-concurrency benchmark runner supporting simultaneous parallel execution of
 * N Producer threads and M Consumer worker threads streaming 100,000+ messages concurrently.
 */
public final class BenchmarkRunner {

    private static final Logger log = LoggerFactory.getLogger(BenchmarkRunner.class);

    private final IDistributedQueue queue;
    private final int warmMessagesPerQueue;
    private final int hotMessagesPerQueue;
    private final int warmQueuesCount;
    private final int hotQueuesCount;
    private final int producerThreads;
    private final int consumerThreads;
    private final boolean simulateProducerCrash;
    private final boolean simulateConsumerCrash;
    private final Duration pollTimeout;

    public BenchmarkRunner(
            IDistributedQueue queue,
            int warmMessagesPerQueue,
            int hotMessagesPerQueue,
            int warmQueuesCount,
            int hotQueuesCount,
            int producerThreads,
            int consumerThreads,
            boolean simulateProducerCrash,
            boolean simulateConsumerCrash,
            Duration pollTimeout
    ) {
        this.queue = Objects.requireNonNull(queue, "queue must not be null");
        this.warmMessagesPerQueue = warmMessagesPerQueue;
        this.hotMessagesPerQueue = hotMessagesPerQueue;
        this.warmQueuesCount = warmQueuesCount;
        this.hotQueuesCount = hotQueuesCount;
        this.producerThreads = Math.max(1, producerThreads);
        this.consumerThreads = Math.max(1, consumerThreads);
        this.simulateProducerCrash = simulateProducerCrash;
        this.simulateConsumerCrash = simulateConsumerCrash;
        this.pollTimeout = pollTimeout != null ? pollTimeout : Duration.ofMillis(20);
    }

    public BenchmarkRunner(
            IDistributedQueue queue,
            int warmMessagesPerQueue,
            int hotMessagesPerQueue,
            int producerThreads,
            int consumerThreads,
            boolean simulateProducerCrash,
            boolean simulateConsumerCrash,
            Duration pollTimeout
    ) {
        this(queue, warmMessagesPerQueue, hotMessagesPerQueue, 5, 5, producerThreads, consumerThreads,
                simulateProducerCrash, simulateConsumerCrash, pollTimeout);
    }

    public FairnessMetricsCollector runBenchmark() throws InterruptedException {
        FairnessMetricsCollector metrics = new FairnessMetricsCollector();
        WorkloadSimulator simulator = new WorkloadSimulator(
                queue,
                warmMessagesPerQueue,
                hotMessagesPerQueue,
                warmQueuesCount,
                hotQueuesCount,
                producerThreads,
                simulateProducerCrash,
                metrics
        );

        List<String> emptyQueues = simulator.getEmptyQueues();
        List<String> warmQueues = simulator.getWarmQueues();
        List<String> hotQueues = simulator.getHotQueues();
        long expectedTotal = simulator.getTotalExpectedMessages();

        log.info("====================================================================================================");
        log.info(" Starting Simultaneous Parallel Benchmark: {} Producers x {} Consumers",
                producerThreads, consumerThreads);
        log.info(" 100 Queues Total (1 Single JetStream Stream): 90 Empty, 5 Warm ({} msgs/q), 5 Hot ({} msgs/q)",
                warmMessagesPerQueue, hotMessagesPerQueue);
        log.info(" Total Expected Volume: {} messages ({} MB) [10KB per message]",
                String.format("%,d", expectedTotal),
                String.format("%.2f", (expectedTotal * PayloadGenerator.TARGET_PAYLOAD_SIZE) / (1024.0 * 1024.0)));
        if (simulateProducerCrash) log.warn(" ⚠️ PRODUCER CRASH SIMULATION ENABLED: 1 producer will crash mid-way");
        if (simulateConsumerCrash) log.warn(" ⚠️ CONSUMER CRASH SIMULATION ENABLED: 1 consumer will crash without ACK");
        log.info("====================================================================================================");

        ExecutorService producerPool = Executors.newFixedThreadPool(producerThreads);
        ExecutorService consumerPool = Executors.newFixedThreadPool(consumerThreads);

        AtomicLong dequeuedCount = new AtomicLong(0);
        AtomicBoolean stopConsumers = new AtomicBoolean(false);
        AtomicBoolean consumerCrashInjected = new AtomicBoolean(false);

        // 1. Launch Producer Threads concurrently in the background
        CompletableFuture<Long> producerFuture = simulator.startAsyncWorkload(producerPool);

        // 2. Launch Consumer Worker Threads concurrently in parallel
        metrics.startReceiving();
        log.info("Launching {} Concurrent Consumer Worker Threads with Fair Round-Robin in parallel...", consumerThreads);

        ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor();
        reporter.scheduleAtFixedRate(() -> {
            long sent = metrics.getTotalMessagesSent();
            long received = dequeuedCount.get();
            long backlog = Math.max(0, sent - received);
            double pct = (received * 100.0) / Math.max(1, expectedTotal);

            log.info("Live: [Recv: {} / {} ({})] | SEND: {} msgs/s ({} MB/s) | RECV: {} msgs/s ({} MB/s) | Backlog: {} msgs",
                    String.format("%,d", received),
                    String.format("%,d", expectedTotal),
                    String.format("%.1f%%", pct),
                    String.format("%,.1f", metrics.getSendTps()),
                    String.format("%.2f", metrics.getSendMbPerSec()),
                    String.format("%,.1f", metrics.getRecvTps()),
                    String.format("%.2f", metrics.getRecvMbPerSec()),
                    String.format("%,d", backlog));
        }, 1, 1, TimeUnit.SECONDS);

        List<Future<?>> consumerFutures = new ArrayList<>(consumerThreads);

        for (int workerId = 1; workerId <= consumerThreads; workerId++) {
            final int id = workerId;
            consumerFutures.add(consumerPool.submit(() -> {
                int emptyPolls = 0;
                while (!stopConsumers.get()) {
                    try {
                        QueueMessage msg = queue.dequeueFair(pollTimeout);
                        if (msg != null) {
                            emptyPolls = 0;

                            // Validate 10KB payload integrity
                            if (!PayloadGenerator.validatePayload(msg.data())) {
                                log.error("Corrupted payload detected on queue {} seq {}",
                                        msg.queueName(), msg.sequence());
                            }

                            // Simulate Consumer Crash: worker 1 crashes once on a message WITHOUT acking
                            if (simulateConsumerCrash && id == 1 && consumerCrashInjected.compareAndSet(false, true)) {
                                metrics.recordConsumerCrash();
                                log.warn("💥 [SIMULATED CONSUMER CRASH] Worker-1 crashed abruptly on queue {} seq {} WITHOUT ACK!",
                                        msg.queueName(), msg.sequence());
                                throw new RuntimeException("Simulated unexpected crash of Consumer Worker-1");
                            }

                            queue.ack(msg);
                            metrics.recordMessage(msg);
                            long current = dequeuedCount.incrementAndGet();

                            if (producerFuture.isDone() && current >= expectedTotal) {
                                stopConsumers.set(true);
                                break;
                            }
                        } else {
                            emptyPolls++;
                            // If producers are finished and all expected messages received, exit
                            if (producerFuture.isDone() && dequeuedCount.get() >= expectedTotal) {
                                stopConsumers.set(true);
                                break;
                            }
                            if (producerFuture.isDone() && emptyPolls > 500 && dequeuedCount.get() >= metrics.getTotalMessagesSent()) {
                                break;
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }));
        }

        try {
            // Await producers completion
            Long totalProduced = producerFuture.get();
            log.info("All Producer threads finished. Total produced = {} messages. Draining remaining consumer buffers...",
                    String.format("%,d", totalProduced));

            // Await consumers completion
            for (Future<?> f : consumerFutures) {
                try {
                    f.get();
                } catch (ExecutionException e) {
                    log.warn("Consumer worker finished: {}", e.getCause().getMessage());
                }
            }
        } catch (Exception e) {
            log.error("Error during parallel benchmark execution", e);
        } finally {
            reporter.shutdownNow();
            metrics.stopReceiving();
            producerPool.shutdownNow();
            consumerPool.shutdownNow();
        }

        // Print final report
        String report = metrics.generateFullReport(
                producerThreads,
                consumerThreads,
                emptyQueues,
                warmQueues,
                hotQueues
        );
        System.out.println(report);

        return metrics;
    }
}
