package com.example.nats.core;

import com.example.nats.config.NatsQueueConfig;
import io.nats.client.*;
import io.nats.client.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Manages the single persistent NATS JetStream stream and the 100 durable consumers.
 * Enforces the rule: queuename == durable consumer name.
 */
public final class StreamManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(StreamManager.class);

    static {
        java.util.logging.Logger.getLogger("io.nats").setLevel(java.util.logging.Level.OFF);
        java.util.logging.Logger.getLogger("io.nats.client").setLevel(java.util.logging.Level.OFF);
    }

    private final NatsQueueConfig config;
    private final Connection connection;
    private final JetStreamManagement jsm;
    private final JetStream jetStream;

    public StreamManager(NatsQueueConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");

        try {
            ErrorListener errorListener = new ErrorListener() {
                @Override
                public void pullStatusWarning(Connection conn, JetStreamSubscription sub, io.nats.client.support.Status status) {
                    // Suppress expected 408 Request Timeout on empty queues
                    if (status != null && status.getCode() == 408) {
                        return;
                    }
                    if (sub != null) {
                        log.debug("NATS pull status: {} on consumer {}", status, sub.getConsumerName());
                    }
                }

                @Override
                public void pullStatusError(Connection conn, JetStreamSubscription sub, io.nats.client.support.Status status) {
                    if (sub != null) {
                        log.warn("NATS pull error: {} on consumer {}", status, sub.getConsumerName());
                    }
                }
            };

            Options.Builder optionsBuilder = Options.builder()
                    .errorListener(errorListener)
                    .connectionName("NatsDistributedQueue")
                    .connectionTimeout(Duration.ofSeconds(10))
                    .pingInterval(Duration.ofSeconds(15))
                    .reconnectWait(Duration.ofSeconds(1))
                    .maxReconnects(-1);

            // Handle comma-separated cluster URLs or single server URL
            if (config.natsUrl().contains(",")) {
                String[] servers = config.natsUrl().split(",");
                for (int i = 0; i < servers.length; i++) {
                    servers[i] = servers[i].trim();
                }
                optionsBuilder.servers(servers);
            } else {
                optionsBuilder.server(config.natsUrl());
            }

            // Authentication options for production NATS / Synadia Cloud
            if (config.credentialsPath() != null && !config.credentialsPath().isBlank()) {
                optionsBuilder.authHandler(Nats.credentials(config.credentialsPath()));
            } else if (config.token() != null && !config.token().isBlank()) {
                optionsBuilder.token(config.token().toCharArray());
            } else if (config.username() != null && config.password() != null) {
                optionsBuilder.userInfo(config.username(), config.password());
            }

            this.connection = Nats.connect(optionsBuilder.build());
            this.jsm = connection.jetStreamManagement();
            this.jetStream = connection.jetStream();
            log.info("Connected to NATS server at {} (Client Server Info: {})",
                    config.natsUrl(), connection.getServerInfo() != null ? connection.getServerInfo().getPort() : "active");
        } catch (Exception e) {
            throw new RuntimeException("Failed to connect to NATS at " + config.natsUrl(), e);
        }
    }

    public StreamManager(NatsQueueConfig config, Connection existingConnection) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.connection = Objects.requireNonNull(existingConnection, "existingConnection must not be null");
        try {
            this.jsm = connection.jetStreamManagement();
            this.jetStream = connection.jetStream();
        } catch (Exception e) {
            throw new RuntimeException("Failed to obtain JetStream from existing connection", e);
        }
    }

    /**
     * Initializes the single persistent stream and all 100 durable consumers.
     */
    public void initialize() {
        createOrUpdateStream();
        createOrUpdateDurableConsumers();
    }

    /**
     * Creates or updates the single persistent JetStream stream (StorageType.File).
     */
    public void createOrUpdateStream() {
        try {
            StreamConfiguration streamConfig = StreamConfiguration.builder()
                    .name(config.streamName())
                    .subjects(config.streamSubjectPattern())
                    .storageType(config.storageType()) // Persistent: StorageType.File
                    .replicas(config.replicas())       // 1 for local docker, 3 for production HA cluster
                    .retentionPolicy(RetentionPolicy.WorkQueue)
                    .discardPolicy(DiscardPolicy.Old)
                    .duplicateWindow(config.duplicateWindow())
                    .allowMessageSchedules(true)
                    .build();

            boolean exists = false;
            try {
                StreamInfo existingInfo = jsm.getStreamInfo(config.streamName());
                if (existingInfo != null) {
                    if (existingInfo.getConfiguration().getRetentionPolicy() != RetentionPolicy.WorkQueue) {
                        log.info("Existing stream '{}' has different retention policy ({}). Recreating with WorkQueue...",
                                config.streamName(), existingInfo.getConfiguration().getRetentionPolicy());
                        jsm.deleteStream(config.streamName());
                    } else {
                        exists = true;
                    }
                }
            } catch (JetStreamApiException e) {
                if (e.getErrorCode() != 404 && e.getApiErrorCode() != 10059) {
                    throw e;
                }
            }

            if (exists) {
                log.info("Updating existing persistent stream '{}' with subjects '{}' [Storage={}, Replicas={}]",
                        config.streamName(), config.streamSubjectPattern(), config.storageType(), config.replicas());
                jsm.updateStream(streamConfig);
            } else {
                log.info("Creating new single persistent stream '{}' with subjects '{}' [Storage={}, Replicas={}, Retention=WorkQueue]",
                        config.streamName(), config.streamSubjectPattern(), config.storageType(), config.replicas());
                jsm.addStream(streamConfig);
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to create/update stream " + config.streamName(), e);
        }
    }

    /**
     * Creates or updates all 100 durable consumers where queuename == durable consumer name.
     */
    public void createOrUpdateDurableConsumers() {
        List<String> queueNames = config.queueNames();
        log.info("Initializing {} durable consumers (durableName == queueName)...", queueNames.size());

        for (String queueName : queueNames) {
            createOrUpdateDurableConsumer(queueName);
        }

        log.info("Successfully configured all {} durable consumers in stream '{}'",
                queueNames.size(), config.streamName());
    }

    /**
     * Creates or updates an individual durable consumer.
     */
    public void createOrUpdateDurableConsumer(String queueName) {
        try {
            String filterSubject = config.subjectForQueue(queueName);
            String durableName = config.durableNameForQueue(queueName);

            ConsumerConfiguration consumerConfig = ConsumerConfiguration.builder()
                    .durable(durableName)
                    .name(durableName)
                    .filterSubject(filterSubject)
                    .ackPolicy(AckPolicy.Explicit)
                    .deliverPolicy(DeliverPolicy.All)
                    .replayPolicy(ReplayPolicy.Instant)
                    .ackWait(config.ackWait())
                    .maxDeliver(config.maxRedeliveries())
                    .maxAckPending(config.maxAckPending())
                    .build();

            boolean exists = false;
            try {
                ConsumerInfo existing = jsm.getConsumerInfo(config.streamName(), durableName);
                if (existing != null) {
                    exists = true;
                }
            } catch (JetStreamApiException e) {
                if (e.getErrorCode() != 404 && e.getApiErrorCode() != 10014) {
                    throw e;
                }
            }

            if (exists) {
                log.debug("Durable consumer '{}' already exists for filter '{}'", durableName, filterSubject);
            } else {
                jsm.createConsumer(config.streamName(), consumerConfig);
                log.debug("Created durable consumer '{}' filtered on '{}'", durableName, filterSubject);
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to create durable consumer for queue: " + queueName, e);
        }
    }

    /**
     * Purges all messages from the single stream.
     */
    public void purgeStream() {
        try {
            PurgeResponse resp = jsm.purgeStream(config.streamName());
            log.info("Purged {} messages from stream '{}'", resp.getPurged(), config.streamName());
        } catch (Exception e) {
            log.warn("Error purging stream {}: {}", config.streamName(), e.getMessage());
        }
    }

    public Connection getConnection() {
        return connection;
    }

    public JetStreamManagement getJetStreamManagement() {
        return jsm;
    }

    public JetStream getJetStream() {
        return jetStream;
    }

    public NatsQueueConfig getConfig() {
        return config;
    }

    @Override
    public void close() {
        try {
            if (connection != null && connection.getStatus() == Connection.Status.CONNECTED) {
                connection.close();
                log.info("Closed NATS connection");
            }
        } catch (Exception e) {
            log.warn("Error closing NATS connection: {}", e.getMessage());
        }
    }
}
