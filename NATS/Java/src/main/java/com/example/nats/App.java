package com.example.nats;

import com.example.nats.api.IDistributedQueue;
import com.example.nats.benchmark.BenchmarkRunner;
import com.example.nats.config.NatsQueueConfig;
import com.example.nats.core.NatsDistributedQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Main entry point for running the NATS JetStream Fair Round-Robin 100-Queue Benchmark.
 *
 * Demonstrates:
 * 1. Single JetStream stream with persistent file storage.
 * 2. 100 durable consumers (queuename == consumerName).
 * 3. 90 empty queues, 5 warm queues, 5 hot queues with 10KB message payloads.
 * 4. Starvation-free fair round-robin scheduling with adaptive backoff for empty queues.
 * 5. Real-time fairness verification and Jain's fairness index.
 */
public final class App {

    private static final Logger log = LoggerFactory.getLogger(App.class);

    public static void main(String[] args) {
        String natsUrl = System.getenv().getOrDefault("NATS_URL", System.getProperty("nats.url", "nats://localhost:4222"));
        if (args.length > 0 && !args[0].startsWith("-")) {
            natsUrl = args[0];
        }

        int replicas = Integer.parseInt(System.getenv().getOrDefault("NATS_REPLICAS", System.getProperty("nats.replicas", "1")));
        String credentialsPath = System.getenv("NATS_CREDS");
        String token = System.getenv("NATS_TOKEN");
        String username = System.getenv("NATS_USER");
        String password = System.getenv("NATS_PASSWORD");

        int warmMsgs = Integer.parseInt(System.getenv().getOrDefault("WARM_MESSAGES", "200"));
        int hotMsgs = Integer.parseInt(System.getenv().getOrDefault("HOT_MESSAGES", "2000"));
        int totalQueues = Integer.parseInt(System.getenv().getOrDefault("TOTAL_QUEUES", "100"));
        int warmQueues = Integer.parseInt(System.getenv().getOrDefault("WARM_QUEUES", "5"));
        int hotQueues = Integer.parseInt(System.getenv().getOrDefault("HOT_QUEUES", "5"));
        int producerThreads = Integer.parseInt(System.getenv().getOrDefault("PRODUCER_THREADS", "5"));
        int consumerThreads = Integer.parseInt(System.getenv().getOrDefault("CONSUMER_THREADS", "5"));
        boolean simulateCrash = Boolean.parseBoolean(System.getenv().getOrDefault("SIMULATE_CRASH", "false"));
        boolean purgeOnStart = Boolean.parseBoolean(System.getenv().getOrDefault("PURGE_ON_START", "true"));

        int emptyQueues = Math.max(0, totalQueues - warmQueues - hotQueues);

        String streamName = System.getenv().getOrDefault("STREAM_NAME",
                System.getenv().getOrDefault("HOSTNAME", "COMMON"));
        String workQueueType = System.getenv().getOrDefault("WORK_QUEUE_TYPE",
                System.getenv().getOrDefault("HOSTNAME", "WebHook"));
        String workQueuePid = System.getenv().getOrDefault("WORK_QUEUE_PID", "20000");

        log.info("========================================================================");
        log.info("   NATS JETSTREAM FAIR ROUND-ROBIN DISTRIBUTED QUEUE POC (JAVA 25)      ");
        log.info("========================================================================");
        log.info("  NATS Server URL   : {}", natsUrl);
        log.info("  Stream Name       : {}", streamName);
        log.info("  WorkQueue Type    : {}", workQueueType);
        log.info("  WorkQueue PID     : {}", workQueuePid);
        log.info("  Stream Replicas   : {} ({})", replicas, replicas == 1 ? "Standalone / Local Docker" : "High Availability Clustered");
        if (credentialsPath != null) log.info("  Auth Credentials  : {}", credentialsPath);
        if (token != null)           log.info("  Auth Mode         : Token");
        if (username != null)        log.info("  Auth Mode         : User/Pass ({})", username);
        log.info("  Total Queues      : {} ({} empty, {} warm, {} hot)", totalQueues, emptyQueues, warmQueues, hotQueues);
        log.info("  Warm Messages / Q : {}", warmMsgs);
        log.info("  Hot Messages / Q  : {}", hotMsgs);
        log.info("  Producer Threads  : {}", producerThreads);
        log.info("  Consumer Threads  : {}", consumerThreads);
        log.info("  Crash Simulation  : {}", simulateCrash);
        log.info("  Payload Size      : 10 KB (10,240 bytes)");
        log.info("========================================================================");

        NatsQueueConfig config = NatsQueueConfig.builder()
                .natsUrl(natsUrl)
                .streamName(streamName)
                .subjectPrefix("")
                .workQueueType(workQueueType)
                .workQueuePid(workQueuePid)
                .replicas(replicas)
                .credentialsPath(credentialsPath)
                .token(token)
                .credentials(username, password)
                .totalQueues(totalQueues)
                .emptyQueueInitialBackoff(Duration.ofMillis(50))
                .emptyQueueMaxBackoff(Duration.ofSeconds(1))
                .pullTimeout(Duration.ofMillis(1))
                .build();

        try (IDistributedQueue queue = new NatsDistributedQueue(config)) {
            // Clean slate: purge existing messages before benchmark if requested
            if (purgeOnStart && queue instanceof NatsDistributedQueue ndq) {
                ndq.getStreamManager().purgeStream();
            }

            BenchmarkRunner runner = new BenchmarkRunner(
                    queue,
                    warmMsgs,
                    hotMsgs,
                    warmQueues,
                    hotQueues,
                    producerThreads,
                    consumerThreads,
                    simulateCrash,
                    simulateCrash,
                    Duration.ofMillis(20)
            );

            runner.runBenchmark();

            log.info("Benchmark execution completed successfully.");
        } catch (Exception e) {
            log.error("Fatal error during benchmark execution", e);
            System.exit(1);
        }
    }
}
