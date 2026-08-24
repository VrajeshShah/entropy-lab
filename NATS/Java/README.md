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
```

---

## 📊 Measured Benchmark Summary

| Benchmark Scenario | Payload Volume | Send Ingest Rate | Recv Dequeue Rate | Jain's Fairness Index |
| :--- | :---: | :---: | :---: | :---: |
| **100 Queues (90 Empty, 5 Warm, 5 Hot)** - 100k msgs | 976.56 MB (~1 GB) | `1,446.28 msgs/s` (14.12 MB/s) | `1,366.55 msgs/s` (13.35 MB/s) | **`1.0000`** |
| **10 Queues (ALL HOT)** - 100k msgs | 976.56 MB (~1 GB) | `1,797.72 msgs/s` (17.56 MB/s) | `1,645.93 msgs/s` (16.07 MB/s) | **`1.0000`** |
| **Scheduled Delivery ($\Delta$ Jitter)** - 3s delay | 10 KB | Instant Enqueue | Delivered after delay | **`+571 ms`** jitter |
