# NATS JetStream Fair Round-Robin Distributed Queue (Java 25)

Enterprise-grade distributed queue implementation backed by **NATS 2.14.5 JetStream** with single-stream multi-queue partitioning, durable consumers (`queueName == consumerName`), fair round-robin scheduling across 100 queues with adaptive empty-queue backoff, and scheduled delivery with precision delta tracking.

---

## 🌟 Key Features

1. **Single Persistent JetStream Stream (`StorageType.File`)**:
   * Backed by persistent storage with subject pattern `queues.>`.
   * 100 durable consumers with 1:1 binding (`durableName == queueName`).
2. **Fair Round-Robin Scheduling**:
   * Proportional turn-based interleaved dequeue across active queues (Warm & Hot) with **Jain's Fairness Index $J = 1.0000$**.
3. **Adaptive Queue State Tracker**:
   * Lockless atomic round-robin distribution with dynamic backoff for empty/dormant queues (sub-microsecond skip vs millisecond polling).
4. **Broker-Side Scheduled Delivery & Delta Tracking**:
   * Uses NATS native message scheduling headers (`Nats-Schedule: @at <timestamp>` + `Nats-Schedule-Target`) to hold messages at broker and measure exact delivery jitter ($\Delta$).
5. **Fault Tolerance & Crash Recovery**:
   * Zero message loss on abrupt consumer crashes (unacknowledged messages auto-redelivered by JetStream server).
6. **High Throughput Simultaneous Streaming**:
   * Tested with concurrent **8 Producer Threads x 8 Consumer Worker Threads** processing **100,000 messages (~1 GB)** simultaneously with CRC32 checksum payload validation.
7. **Idempotent Deduplication (`Nats-Msg-Id`)**:
   * Native broker-level deduplication window (`duplicateWindow`). Redundant publishes receive `ack.isDuplicate() == true` without storing duplicates or corrupting state.
8. **Dead Letter Queue (DLQ) & Poison Pill Isolation**:
   * Detects corrupted / poison-pill payloads, captures failure metadata (`X-Failure-Reason`, `X-Delivery-Attempts`, `X-Original-Queue`, `X-Failed-At-Epoch-Ms`), routes to dedicated DLQ, and unblocks subsequent valid messages on the same queue without stalling peer queues.

---

## 🚀 Quick Start

### Prerequisites
* Java 25 (with preview features enabled)
* Docker & Docker Compose
* Maven 3.9+

### Makefile Commands

```bash
# 1. Start NATS Server (Docker)
make docker-up

# 2. Run All Unit & Integration Tests (18 tests)
make test

# 3. Run Standard Benchmark (5 Producers x 5 Consumers, 100 Queues)
make benchmark

# 4. Run 100k Messages Simultaneous Benchmark (8 Producers x 8 Consumers)
make benchmark-100k

# 5. Run RAW Throughput Benchmark (10 Queues ALL HOT, 100k Messages)
make raw-throughput-100k

# 6. Run Fault-Tolerance & Crash Simulation Test
make crash-test

# 7. Run Latency Percentiles Microbenchmark
make latency-benchmark

# 8. Run Scheduled Delivery Unit Tests & Delta Verification
make scheduled-test

# 9. Run Interactive Scheduled Delivery Demo (e.g. 5 seconds delay)
make scheduled-demo DELAY_SECONDS=5

# 10. Run Idempotent Deduplication Test
make dedup-test

# 11. Run Dead Letter Queue (DLQ) & Poison Pill Isolation Test
make dlq-test

# 12. Run on Remote/Production 3-Node NATS Cluster with Replicas=3
make prod-run NATS_URL="nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222" NATS_REPLICAS=3

# 13. Run 100k Benchmark on Production Cluster with Replicas=3
make prod-benchmark-100k NATS_URL="nats://nats-1:4222,nats://nats-2:4222,nats://nats-3:4222" NATS_REPLICAS=3

# 14. Build Docker Container Image
make docker-build

# 15. Run Containerized Benchmark
make docker-run
```

---

## 🏭 Production & HA Cluster Configuration

You can seamlessly connect to standalone local Docker or multi-node production HA clusters using environment variables:

| Environment Variable | Description | Default | Production HA Example |
| :--- | :--- | :--- | :--- |
| `NATS_URL` | NATS Server URL or comma-separated cluster nodes | `nats://localhost:4222` | `nats://nats-node-1:4222,nats://nats-node-2:4222,nats://nats-node-3:4222` |
| `NATS_REPLICAS` | Stream replica count for JetStream storage | `1` (Local) | `3` (Raft 3-node HA quorum) |
| `NATS_CREDS` | Path to User Credentials file (`.creds` / JWT / NKey) | _None_ | `/etc/nats/prod-app.creds` |
| `NATS_TOKEN` | Auth Token (if token auth enabled) | _None_ | `s3cr3t-t0k3n` |
| `NATS_USER` | Username (if basic auth enabled) | _None_ | `queue_admin` |
| `NATS_PASSWORD` | Password (if basic auth enabled) | _None_ | `P@ssw0rd123!` |

---

## 📊 Measured Benchmark Summary

| Benchmark Scenario | Payload Volume | Send Ingest Rate | Recv Dequeue Rate | Jain's Fairness Index |
| :--- | :---: | :---: | :---: | :---: |
| **100 Queues (90 Empty, 5 Warm, 5 Hot)** - 100k msgs | 976.56 MB (~1 GB) | `1,446.28 msgs/s` (14.12 MB/s) | `1,366.55 msgs/s` (13.35 MB/s) | **`1.0000`** |
| **10 Queues (ALL HOT)** - 100k msgs | 976.56 MB (~1 GB) | `1,797.72 msgs/s` (17.56 MB/s) | `1,645.93 msgs/s` (16.07 MB/s) | **`1.0000`** |
| **Scheduled Delivery ($\Delta$ Jitter)** - 3s delay | 10 KB | Instant Enqueue | Delivered after delay | **`+571 ms`** jitter |
| **Idempotent Deduplication (`Nats-Msg-Id`)** - 100 publishes (50 dups) | 500 KB | Instant Enqueue | 50 unique delivered | **`0 duplicate leaks`** |
| **Dead Letter Queue (Poison Pill)** - 1 poison + 5 valid | 60 KB | Instant Enqueue | 5 unblocked + 1 in DLQ | **`100% queue unblock`** |
