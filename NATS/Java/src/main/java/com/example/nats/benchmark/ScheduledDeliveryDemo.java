package com.example.nats.benchmark;

import com.example.nats.api.QueueMessage;
import com.example.nats.config.NatsQueueConfig;
import com.example.nats.core.NatsDistributedQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;

/**
 * Scheduled Delivery Demo & Delta Verification:
 * Allows configuring any delay (e.g. 180 seconds / 3 minutes, or 5 seconds)
 * and verifies that NATS JetStream broker holds the message until the delay expires,
 * then measures the exact delivery delta (early/late jitter).
 */
public final class ScheduledDeliveryDemo {

    private static final Logger log = LoggerFactory.getLogger(ScheduledDeliveryDemo.class);
    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ISO_INSTANT;

    public static void main(String[] args) throws Exception {
        String natsUrl = System.getenv().getOrDefault("NATS_URL", System.getProperty("nats.url", "nats://localhost:4222"));
        int delaySeconds = Integer.parseInt(System.getenv().getOrDefault("DELAY_SECONDS", "5"));
        int replicas = Integer.parseInt(System.getenv().getOrDefault("NATS_REPLICAS", System.getProperty("nats.replicas", "1")));

        log.info("========================================================================================");
        log.info("              NATS JETSTREAM SCHEDULED / DELAYED DELIVERY DEMO                          ");
        log.info("========================================================================================");
        log.info("  NATS Server URL     : {}", natsUrl);
        log.info("  Stream Replicas     : {}", replicas);
        log.info("  Target Scheduled Delay: {} seconds ({} minutes)", delaySeconds, String.format("%.2f", delaySeconds / 60.0));
        log.info("  Payload Size        : 10 KB (10,240 bytes)");
        log.info("========================================================================================");

        NatsQueueConfig config = NatsQueueConfig.builder()
                .natsUrl(natsUrl)
                .streamName("SCHEDULED_DEMO_STREAM")
                .subjectPrefix("demo_sched.")
                .replicas(replicas)
                .credentialsPath(System.getenv("NATS_CREDS"))
                .token(System.getenv("NATS_TOKEN"))
                .credentials(System.getenv("NATS_USER"), System.getenv("NATS_PASSWORD"))
                .totalQueues(10)
                .queueNamePrefix("demo_q_")
                .emptyQueueInitialBackoff(Duration.ofMillis(50))
                .emptyQueueMaxBackoff(Duration.ofSeconds(1))
                .pullTimeout(Duration.ofMillis(50))
                .build();

        try (NatsDistributedQueue queue = new NatsDistributedQueue(config)) {
            queue.getStreamManager().purgeStream();

            String targetQueue = "demo_q_001";
            Duration delay = Duration.ofSeconds(delaySeconds);
            byte[] payload = PayloadGenerator.generate10KbPayload(targetQueue, 1);

            Instant publishedAt = Instant.now();
            Instant expectedDeliveryAt = publishedAt.plus(delay);

            log.info("📤 Publishing message with broker-side delay header [Nats-Msg-Delay: {}s] to '{}'...",
                    delaySeconds, targetQueue);
            queue.enqueueDelayed(targetQueue, payload, delay);
            log.info("✅ Published successfully at: {}", TIME_FMT.format(publishedAt));
            log.info("🎯 Expected delivery target : {}", TIME_FMT.format(expectedDeliveryAt));
            log.info("⏳ Broker is holding the message... Waiting for delivery...");

            Instant deliveredAt = null;
            QueueMessage deliveredMsg = null;

            long deadline = System.currentTimeMillis() + (delaySeconds * 1000L) + 15_000L;
            long lastPrintSec = -1;

            while (System.currentTimeMillis() < deadline) {
                long elapsedSec = Duration.between(publishedAt, Instant.now()).toSeconds();
                long remainingSec = Math.max(0, delaySeconds - elapsedSec);

                if (elapsedSec != lastPrintSec && remainingSec > 0 && (remainingSec % 5 == 0 || remainingSec <= 3)) {
                    log.info("  Holding at broker... Remaining: {} seconds (Elapsed: {}s / {}s)",
                            remainingSec, elapsedSec, delaySeconds);
                    lastPrintSec = elapsedSec;
                }

                QueueMessage msg = queue.dequeueFair(Duration.ofMillis(100));
                if (msg != null) {
                    deliveredAt = Instant.now();
                    deliveredMsg = msg;
                    queue.ack(msg);
                    break;
                }
                Thread.sleep(50);
            }

            if (deliveredMsg == null) {
                log.error("❌ ERROR: Message was NOT delivered within timeout!");
                System.exit(1);
            }

            long totalElapsedMs = Duration.between(publishedAt, deliveredAt).toMillis();
            long deltaMs = Duration.between(expectedDeliveryAt, deliveredAt).toMillis();
            double deltaSec = deltaMs / 1000.0;
            boolean isValid = PayloadGenerator.validatePayload(deliveredMsg.data());

            System.out.println("\n========================================================================================");
            System.out.println("                         SCHEDULED DELIVERY VERIFICATION REPORT                         ");
            System.out.println("========================================================================================");
            System.out.printf("  Target Queue              : %s%n", targetQueue);
            System.out.printf("  Configured Delay          : %,d seconds (%,d ms / %.2f minutes)%n",
                    delaySeconds, delaySeconds * 1000L, delaySeconds / 60.0);
            System.out.printf("  Published Timestamp       : %s%n", TIME_FMT.format(publishedAt));
            System.out.printf("  Expected Delivery Target  : %s%n", TIME_FMT.format(expectedDeliveryAt));
            System.out.printf("  Actual Delivery Timestamp : %s%n", TIME_FMT.format(deliveredAt));
            System.out.printf("  Total Elapsed Duration    : %,d ms (%.3f seconds)%n", totalElapsedMs, totalElapsedMs / 1000.0);
            System.out.println("----------------------------------------------------------------------------------------");
            if (deltaMs >= 0) {
                System.out.printf("  DELIVERY STATUS           : ✅ DELIVERED ON TIME (+%,d ms / +%.3f sec jitter)%n", deltaMs, deltaSec);
            } else {
                System.out.printf("  DELIVERY STATUS           : ⚠️ DELIVERED EARLY (%,d ms before target)%n", deltaMs);
            }
            System.out.printf("  Payload Checksum Valid    : %s (10,240 bytes)%n", isValid ? "✅ PASSED (CRC32 Verified)" : "❌ FAILED");
            System.out.println("========================================================================================");
        }
    }
}
