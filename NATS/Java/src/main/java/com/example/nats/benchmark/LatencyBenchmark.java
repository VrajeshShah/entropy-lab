package com.example.nats.benchmark;

import com.example.nats.api.IDistributedQueue;
import com.example.nats.api.QueueMessage;
import com.example.nats.config.NatsQueueConfig;
import com.example.nats.core.NatsDistributedQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;

/**
 * Micro-benchmarks precise per-message dequeue latencies across:
 * 1. Empty Queues (Dormant skip vs Active probe)
 * 2. Warm Queues (Moderate load, 10KB payloads)
 * 3. Hot Queues (High-contention sustained stream, 10KB payloads)
 */
public final class LatencyBenchmark {

    private static final Logger log = LoggerFactory.getLogger(LatencyBenchmark.class);

    public record LatencyStats(
            String tier,
            long sampleCount,
            double minUs,
            double avgUs,
            double p50Us,
            double p90Us,
            double p99Us,
            double maxUs
    ) {
        public static LatencyStats fromNanos(String tier, List<Long> nanos) {
            if (nanos.isEmpty()) {
                return new LatencyStats(tier, 0, 0, 0, 0, 0, 0, 0);
            }
            List<Long> sorted = new ArrayList<>(nanos);
            Collections.sort(sorted);

            double sum = 0;
            for (long n : sorted) sum += n;
            double avg = sum / sorted.size() / 1000.0;
            double min = sorted.getFirst() / 1000.0;
            double max = sorted.getLast() / 1000.0;
            double p50 = sorted.get((int) (sorted.size() * 0.50)) / 1000.0;
            double p90 = sorted.get((int) (sorted.size() * 0.90)) / 1000.0;
            double p99 = sorted.get((int) (sorted.size() * 0.99)) / 1000.0;

            return new LatencyStats(tier, sorted.size(), min, avg, p50, p90, p99, max);
        }
    }

    public static void main(String[] args) throws Exception {
        String natsUrl = System.getenv().getOrDefault("NATS_URL", System.getProperty("nats.url", "nats://localhost:4222"));
        int replicas = Integer.parseInt(System.getenv().getOrDefault("NATS_REPLICAS", System.getProperty("nats.replicas", "1")));

        NatsQueueConfig config = NatsQueueConfig.builder()
                .natsUrl(natsUrl)
                .streamName("LATENCY_BENCHMARK_STREAM")
                .subjectPrefix("latency_queues.")
                .replicas(replicas)
                .credentialsPath(System.getenv("NATS_CREDS"))
                .token(System.getenv("NATS_TOKEN"))
                .credentials(System.getenv("NATS_USER"), System.getenv("NATS_PASSWORD"))
                .totalQueues(100)
                .queueNamePrefix("lq_")
                .emptyQueueInitialBackoff(Duration.ofMillis(50))
                .emptyQueueMaxBackoff(Duration.ofSeconds(1))
                .pullTimeout(Duration.ofMillis(1))
                .build();

        try (NatsDistributedQueue queue = new NatsDistributedQueue(config)) {
            queue.getStreamManager().purgeStream();

            List<String> allQueues = queue.getRegisteredQueues();
            List<String> emptyQueues = allQueues.subList(0, 90);
            List<String> warmQueues = allQueues.subList(90, 95);
            List<String> hotQueues = allQueues.subList(95, 100);

            // Populate warm (100 msgs/q) & hot (1,000 msgs/q)
            for (String wq : warmQueues) {
                for (int i = 1; i <= 100; i++) {
                    queue.enqueue(wq, PayloadGenerator.generate10KbPayload(wq, i));
                }
            }
            for (String hq : hotQueues) {
                for (int i = 1; i <= 1000; i++) {
                    queue.enqueue(hq, PayloadGenerator.generate10KbPayload(hq, i));
                }
            }

            List<Long> hotLatencies = new ArrayList<>();
            List<Long> warmLatencies = new ArrayList<>();
            List<Long> emptyDormantSkipLatencies = new ArrayList<>();

            // 1. Measure dormant empty queue skip overhead (skipping 90 empty queues)
            for (int i = 0; i < 500; i++) {
                long t0 = System.nanoTime();
                int idx = queue.getTracker().getNextEligibleQueueIndex(Duration.ofMillis(1));
                long t1 = System.nanoTime();
                if (idx >= 90) { // Landed on an active warm/hot queue after skipping dormant empty queues
                    emptyDormantSkipLatencies.add(t1 - t0);
                }
            }

            // 2. Consume messages and measure per-message dequeue latency
            int totalMessages = (5 * 100) + (5 * 1000); // 5,500 messages
            for (int i = 0; i < totalMessages; i++) {
                long t0 = System.nanoTime();
                QueueMessage msg = queue.dequeueFair(Duration.ofSeconds(2));
                long t1 = System.nanoTime();

                if (msg != null) {
                    queue.ack(msg);
                    long elapsedNanos = t1 - t0;
                    if (msg.queueName().compareTo("lq_096") >= 0) {
                        hotLatencies.add(elapsedNanos);
                    } else if (msg.queueName().compareTo("lq_091") >= 0) {
                        warmLatencies.add(elapsedNanos);
                    }
                }
            }

            LatencyStats emptyStats = LatencyStats.fromNanos("Empty Queue (Dormant Skip)", emptyDormantSkipLatencies);
            LatencyStats warmStats = LatencyStats.fromNanos("Warm Queue (10KB Payload)", warmLatencies);
            LatencyStats hotStats = LatencyStats.fromNanos("Hot Queue (10KB Payload)", hotLatencies);

            printLatencyReport(emptyStats, warmStats, hotStats);
        }
    }

    private static void printLatencyReport(LatencyStats empty, LatencyStats warm, LatencyStats hot) {
        System.out.println("\n====================================================================================================");
        System.out.println("                         PER-QUEUE READ & LATENCY BENCHMARK REPORT                                  ");
        System.out.println("====================================================================================================");
        System.out.printf("%-30s | %-10s | %-10s | %-10s | %-10s | %-10s | %-10s%n",
                "Queue Type", "Samples", "Min", "Avg (Mean)", "P50 (Median)", "P90", "P99");
        System.out.println("-------------------------------+------------+------------+------------+------------+------------+-----------");
        printRow(empty);
        printRow(warm);
        printRow(hot);
        System.out.println("====================================================================================================");
    }

    private static void printRow(LatencyStats s) {
        System.out.printf("%-30s | %,10d | %7.2f µs | %7.2f µs | %7.2f µs | %7.2f µs | %7.2f µs%n",
                s.tier, s.sampleCount, s.minUs, s.avgUs, s.p50Us, s.p90Us, s.p99Us);
    }
}
