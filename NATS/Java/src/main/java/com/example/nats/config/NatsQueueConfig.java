package com.example.nats.config;

import io.nats.client.api.StorageType;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Immutable configuration settings for the NATS JetStream Distributed Queue.
 */
public record NatsQueueConfig(
        String natsUrl,
        String streamName,
        String subjectPrefix,
        int totalQueues,
        String workQueueType,
        String workQueuePid,
        String queueNamePrefix,
        StorageType storageType,
        int replicas,
        Duration ackWait,
        int maxRedeliveries,
        long maxAckPending,
        Duration duplicateWindow,
        String dlqSubjectPrefix,
        String credentialsPath,
        String token,
        String username,
        String password,
        Duration emptyQueueInitialBackoff,
        Duration emptyQueueMaxBackoff,
        int pullBatchSize,
        Duration pullTimeout,
        List<String> queueNames
) {
    public NatsQueueConfig {
        Objects.requireNonNull(natsUrl, "natsUrl must not be null");
        Objects.requireNonNull(streamName, "streamName must not be null");
        Objects.requireNonNull(subjectPrefix, "subjectPrefix must not be null");
        Objects.requireNonNull(workQueueType, "workQueueType must not be null");
        Objects.requireNonNull(workQueuePid, "workQueuePid must not be null");
        Objects.requireNonNull(storageType, "storageType must not be null");
        Objects.requireNonNull(ackWait, "ackWait must not be null");
        Objects.requireNonNull(duplicateWindow, "duplicateWindow must not be null");
        Objects.requireNonNull(dlqSubjectPrefix, "dlqSubjectPrefix must not be null");
        Objects.requireNonNull(emptyQueueInitialBackoff, "emptyQueueInitialBackoff must not be null");
        Objects.requireNonNull(emptyQueueMaxBackoff, "emptyQueueMaxBackoff must not be null");
        Objects.requireNonNull(pullTimeout, "pullTimeout must not be null");

        if (totalQueues <= 0) {
            throw new IllegalArgumentException("totalQueues must be > 0");
        }
        if (replicas < 1 || replicas > 5) {
            throw new IllegalArgumentException("replicas must be between 1 and 5 (got " + replicas + ")");
        }
        if (queueNames == null || queueNames.isEmpty()) {
            List<String> generated = new ArrayList<>(totalQueues);
            if (queueNamePrefix != null && !queueNamePrefix.isEmpty()) {
                for (int i = 1; i <= totalQueues; i++) {
                    generated.add(String.format("%s%03d", queueNamePrefix, i));
                }
            } else {
                for (int i = 0; i < totalQueues; i++) {
                    generated.add(String.format("%s.%s.%05d", workQueueType, workQueuePid, i));
                }
            }
            queueNames = Collections.unmodifiableList(generated);
        } else {
            queueNames = Collections.unmodifiableList(new ArrayList<>(queueNames));
        }
    }

    /**
     * Constructs subject for a given queue: e.g. "WebHook.20000.00000".
     */
    public String subjectForQueue(String queueName) {
        if (subjectPrefix.isEmpty()) {
            return queueName;
        }
        return subjectPrefix.endsWith(".") ? subjectPrefix + queueName : subjectPrefix + "." + queueName;
    }

    /**
     * Maps a queue name to a valid NATS durable consumer name (dots replaced with underscores).
     * e.g. "WebHook.20000.00000" -> "WebHook_20000_00000"
     */
    public String durableNameForQueue(String queueName) {
        return queueName.replace('.', '_');
    }

    /**
     * Constructs DLQ subject for a given queue: e.g. "dlq.WebHook.20000.00000".
     */
    public String subjectForDlq(String queueName) {
        return dlqSubjectPrefix.endsWith(".") ? dlqSubjectPrefix + queueName : dlqSubjectPrefix + "." + queueName;
    }

    /**
     * Wildcard stream subject pattern: e.g. "WebHook.>" or "queues.>".
     */
    public String streamSubjectPattern() {
        if (subjectPrefix.isEmpty()) {
            return workQueueType + ".>";
        }
        return subjectPrefix.endsWith(".") ? subjectPrefix + ">" : subjectPrefix + ".>";
    }

    public static Builder builder() {
        return new Builder();
    }

    public static NatsQueueConfig defaultConfig() {
        return builder().build();
    }

    public static class Builder {
        private String natsUrl = "nats://localhost:4222";
        private String streamName = "COMMON";
        private String subjectPrefix = "";
        private int totalQueues = 100;
        private String workQueueType = "WebHook";
        private String workQueuePid = "20000";
        private String queueNamePrefix = null;
        private StorageType storageType = StorageType.File; // Persistent queue only
        private int replicas = 1; // Default 1 for standalone docker, 3 for production HA cluster
        private Duration ackWait = Duration.ofSeconds(30);
        private int maxRedeliveries = 5;
        private long maxAckPending = 20_000;
        private Duration duplicateWindow = Duration.ofMinutes(2);
        private String dlqSubjectPrefix = "dlq.";
        private String credentialsPath;
        private String token;
        private String username;
        private String password;
        private Duration emptyQueueInitialBackoff = Duration.ofMillis(20);
        private Duration emptyQueueMaxBackoff = Duration.ofMillis(200);
        private int pullBatchSize = 1;
        private Duration pullTimeout = Duration.ofMillis(2);
        private List<String> queueNames;

        public Builder natsUrl(String natsUrl) {
            this.natsUrl = natsUrl;
            return this;
        }

        public Builder streamName(String streamName) {
            this.streamName = streamName;
            return this;
        }

        public Builder subjectPrefix(String subjectPrefix) {
            this.subjectPrefix = subjectPrefix;
            return this;
        }

        public Builder workQueueType(String workQueueType) {
            this.workQueueType = workQueueType;
            return this;
        }

        public Builder workQueuePid(String workQueuePid) {
            this.workQueuePid = workQueuePid;
            return this;
        }

        public Builder totalQueues(int totalQueues) {
            this.totalQueues = totalQueues;
            return this;
        }

        public Builder queueNamePrefix(String queueNamePrefix) {
            this.queueNamePrefix = queueNamePrefix;
            return this;
        }

        public Builder storageType(StorageType storageType) {
            this.storageType = storageType;
            return this;
        }

        public Builder replicas(int replicas) {
            this.replicas = replicas;
            return this;
        }

        public Builder ackWait(Duration ackWait) {
            this.ackWait = ackWait;
            return this;
        }

        public Builder maxRedeliveries(int maxRedeliveries) {
            this.maxRedeliveries = maxRedeliveries;
            return this;
        }

        public Builder maxAckPending(long maxAckPending) {
            this.maxAckPending = maxAckPending;
            return this;
        }

        public Builder duplicateWindow(Duration duplicateWindow) {
            this.duplicateWindow = duplicateWindow;
            return this;
        }

        public Builder dlqSubjectPrefix(String dlqSubjectPrefix) {
            this.dlqSubjectPrefix = dlqSubjectPrefix;
            return this;
        }

        public Builder credentialsPath(String credentialsPath) {
            this.credentialsPath = credentialsPath;
            return this;
        }

        public Builder token(String token) {
            this.token = token;
            return this;
        }

        public Builder credentials(String username, String password) {
            this.username = username;
            this.password = password;
            return this;
        }

        public Builder emptyQueueInitialBackoff(Duration emptyQueueInitialBackoff) {
            this.emptyQueueInitialBackoff = emptyQueueInitialBackoff;
            return this;
        }

        public Builder emptyQueueMaxBackoff(Duration emptyQueueMaxBackoff) {
            this.emptyQueueMaxBackoff = emptyQueueMaxBackoff;
            return this;
        }

        public Builder pullBatchSize(int pullBatchSize) {
            this.pullBatchSize = pullBatchSize;
            return this;
        }

        public Builder pullTimeout(Duration pullTimeout) {
            this.pullTimeout = pullTimeout;
            return this;
        }

        public Builder queueNames(List<String> queueNames) {
            this.queueNames = queueNames;
            return this;
        }

        public NatsQueueConfig build() {
            return new NatsQueueConfig(
                    natsUrl,
                    streamName,
                    subjectPrefix,
                    totalQueues,
                    workQueueType,
                    workQueuePid,
                    queueNamePrefix,
                    storageType,
                    replicas,
                    ackWait,
                    maxRedeliveries,
                    maxAckPending,
                    duplicateWindow,
                    dlqSubjectPrefix,
                    credentialsPath,
                    token,
                    username,
                    password,
                    emptyQueueInitialBackoff,
                    emptyQueueMaxBackoff,
                    pullBatchSize,
                    pullTimeout,
                    queueNames
            );
        }
    }
}
