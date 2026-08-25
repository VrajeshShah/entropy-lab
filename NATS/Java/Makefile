# ==============================================================================
# Makefile for NATS Fair Round-Robin Distributed Queue (Java 25 + JNATS 2.26.2)
# ==============================================================================

# Set JAVA_HOME to Java 25 if not already configured
export JAVA_HOME ?= $(shell if [ -d "/usr/local/opt/openjdk@25/libexec/openjdk.jdk/Contents/Home" ]; then echo "/usr/local/opt/openjdk@25/libexec/openjdk.jdk/Contents/Home"; elif [ -d "/usr/local/opt/openjdk@25" ]; then echo "/usr/local/opt/openjdk@25"; else echo "$$JAVA_HOME"; fi)
export PATH := $(JAVA_HOME)/bin:$(PATH)

NATS_URL ?= nats://localhost:4222
NATS_REPLICAS ?= 1
WARM_MESSAGES ?= 200
HOT_MESSAGES ?= 2000
PRODUCER_THREADS ?= 5
CONSUMER_THREADS ?= 5
SIMULATE_CRASH ?= false
DELAY_SECONDS ?= 5

.PHONY: all help build compile test test-unit test-integration docker-up docker-down docker-status docker-logs run benchmark crash-test latency-benchmark clean

all: build test

help:
	@echo "======================================================================"
	@echo " NATS JetStream Fair Round-Robin Distributed Queue Build System       "
	@echo " Java 25 | JNATS 2.26.2 | NATS Server 2.14.5                          "
	@echo "======================================================================"
	@echo "  make build             - Compile Java source files"
	@echo "  make compile           - Compile main and test sources"
	@echo "  make test-unit         - Run fast unit tests"
	@echo "  make test-integration  - Run full integration test suite"
	@echo "  make test              - Run all tests (unit + integration)"
	@echo "  make docker-up         - Start NATS 2.14.5 container with JetStream"
	@echo "  make docker-down       - Stop NATS container"
	@echo "  make docker-status     - Check NATS container health & logs"
	@echo "  make run               - Run benchmark (5 Producers x 5 Consumers)"
	@echo "  make benchmark         - Alias for make run"
	@echo "  make crash-test        - Run benchmark with failure/crash injection"
	@echo "  make latency-benchmark - Run per-queue read latency microbenchmark"
	@echo "  make clean             - Clean build targets"
	@echo "======================================================================"

build:
	@echo "==> Building project with Java 25 (JAVA_HOME=$(JAVA_HOME))..."
	mvn compile

compile:
	@echo "==> Compiling all sources..."
	mvn test-compile

test-unit:
	@echo "==> Running unit tests..."
	mvn test -Dtest=FairnessMetricsCollectorTest,PayloadGeneratorTest,AdaptiveQueueStateTrackerTest

test-integration: docker-up
	@echo "==> Running integration tests..."
	@sleep 2
	mvn test -Dtest=IDistributedQueueIntegrationTest

test:
	@echo "==> Running all tests..."
	mvn test

run-3-processes: docker-up compile
	@echo " Running 3 Simultaneous Instances of Benchmark (Each Producer + Consumer)"
	@echo " 100 Queues: 90 empty, 5 warm, 5 hot across 3 parallel processes          "
	@echo "=========================================================================="
	@PURGE_ON_START=true WARM_MESSAGES=100 HOT_MESSAGES=500 PRODUCER_THREADS=2 CONSUMER_THREADS=2 mvn exec:java > /tmp/p1.log 2>&1 & P1=$$!; \
	 sleep 1; \
	 PURGE_ON_START=false WARM_MESSAGES=100 HOT_MESSAGES=500 PRODUCER_THREADS=2 CONSUMER_THREADS=2 mvn exec:java > /tmp/p2.log 2>&1 & P2=$$!; \
	 PURGE_ON_START=false WARM_MESSAGES=100 HOT_MESSAGES=500 PRODUCER_THREADS=2 CONSUMER_THREADS=2 mvn exec:java > /tmp/p3.log 2>&1 & P3=$$!; \
	 echo "==> Started Process 1 ($$P1), Process 2 ($$P2), Process 3 ($$P3). Waiting for completion..."; \
	 wait $$P1 $$P2 $$P3; \
	 echo "=========================================================================="; \
	 echo "                   ALL 3 PROCESSES COMPLETED SUCCESSFULLY                 "; \
	 echo "\n==================== PROCESS 1 BENCHMARK REPORT ===================="; grep -A 35 "PRODUCTION MULTI-THREADED" /tmp/p1.log || true; \
	 echo "\n==================== PROCESS 2 BENCHMARK REPORT ===================="; grep -A 35 "PRODUCTION MULTI-THREADED" /tmp/p2.log || true; \
	 echo "\n==================== PROCESS 3 BENCHMARK REPORT ===================="; grep -A 35 "PRODUCTION MULTI-THREADED" /tmp/p3.log || true; \
	 rm -f /tmp/p1.log /tmp/p2.log /tmp/p3.log

docker-up:
	@echo "==> Starting NATS 2.14.5 via Docker Compose..."
	docker compose up -d
	@echo "==> Waiting for NATS server to be healthy..."
	@until docker compose ps | grep -q "healthy\|Up"; do sleep 1; done
	@echo "==> NATS is running at $(NATS_URL)"

docker-down:
	@echo "==> Stopping NATS 2.14.5 container..."
	docker compose down

docker-status:
	docker compose ps
	@curl -s http://localhost:8222/varz || true

docker-logs:
	docker compose logs -f nats

docker-build:
	@echo "==> Building Production Docker Image: nats-distributed-queue:latest..."
	docker build -t nats-distributed-queue:latest .

docker-run: docker-up
	@echo "==> Running Containerized Benchmark (NATS_URL=$(NATS_URL), NATS_REPLICAS=$(NATS_REPLICAS))..."
	docker run --rm --net=host \
		-e NATS_URL="$(NATS_URL)" \
		-e NATS_REPLICAS="$(NATS_REPLICAS)" \
		-e WARM_MESSAGES="$(WARM_MESSAGES)" \
		-e HOT_MESSAGES="$(HOT_MESSAGES)" \
		-e PRODUCER_THREADS="$(PRODUCER_THREADS)" \
		-e CONSUMER_THREADS="$(CONSUMER_THREADS)" \
		nats-distributed-queue:latest

run: docker-up
	@echo "==> Running NATS Fair Round-Robin Benchmark ($(PRODUCER_THREADS) Producers x $(CONSUMER_THREADS) Consumers, Replicas=$(NATS_REPLICAS))..."
	NATS_URL=$(NATS_URL) \
	NATS_REPLICAS=$(NATS_REPLICAS) \
	WARM_MESSAGES=$(WARM_MESSAGES) \
	HOT_MESSAGES=$(HOT_MESSAGES) \
	PRODUCER_THREADS=$(PRODUCER_THREADS) \
	CONSUMER_THREADS=$(CONSUMER_THREADS) \
	SIMULATE_CRASH=$(SIMULATE_CRASH) \
	mvn compile exec:java

benchmark: run

benchmark-100k: docker-up
	@echo "==> Running 100,000 Messages Benchmark (8 Producers x 8 Consumers in Parallel, Replicas=$(NATS_REPLICAS))..."
	NATS_URL=$(NATS_URL) \
	NATS_REPLICAS=$(NATS_REPLICAS) \
	WARM_MESSAGES=2000 \
	HOT_MESSAGES=18000 \
	PRODUCER_THREADS=8 \
	CONSUMER_THREADS=8 \
	SIMULATE_CRASH=false \
	mvn compile exec:java

prod-run:
	@echo "==> Running on Production/Remote NATS Cluster (NATS_URL=$(NATS_URL), NATS_REPLICAS=$(NATS_REPLICAS))..."
	NATS_URL=$(NATS_URL) \
	NATS_REPLICAS=$(NATS_REPLICAS) \
	WARM_MESSAGES=$(WARM_MESSAGES) \
	HOT_MESSAGES=$(HOT_MESSAGES) \
	PRODUCER_THREADS=$(PRODUCER_THREADS) \
	CONSUMER_THREADS=$(CONSUMER_THREADS) \
	SIMULATE_CRASH=$(SIMULATE_CRASH) \
	mvn compile exec:java

prod-benchmark-100k:
	@echo "==> Running Production 100k Messages Benchmark (NATS_URL=$(NATS_URL), NATS_REPLICAS=$(NATS_REPLICAS))..."
	NATS_URL=$(NATS_URL) \
	NATS_REPLICAS=$(NATS_REPLICAS) \
	WARM_MESSAGES=2000 \
	HOT_MESSAGES=18000 \
	PRODUCER_THREADS=8 \
	CONSUMER_THREADS=8 \
	SIMULATE_CRASH=false \
	mvn compile exec:java

crash-test: docker-up
	@echo "==> Running Crash & Fault-Tolerance Test (Simulating Producer & Consumer Crashes)..."
	NATS_URL=$(NATS_URL) \
	NATS_REPLICAS=$(NATS_REPLICAS) \
	WARM_MESSAGES=100 \
	HOT_MESSAGES=1000 \
	PRODUCER_THREADS=5 \
	CONSUMER_THREADS=5 \
	SIMULATE_CRASH=true \
	mvn compile exec:java

raw-throughput: docker-up
	@echo "==> Running RAW Throughput Benchmark: 10 Queues ALL HOT (10,000 messages total)..."
	NATS_URL=$(NATS_URL) \
	NATS_REPLICAS=$(NATS_REPLICAS) \
	TOTAL_QUEUES=10 \
	WARM_QUEUES=0 \
	HOT_QUEUES=10 \
	WARM_MESSAGES=0 \
	HOT_MESSAGES=1000 \
	PRODUCER_THREADS=8 \
	CONSUMER_THREADS=8 \
	SIMULATE_CRASH=false \
	mvn compile exec:java

raw-throughput-100k: docker-up
	@echo "==> Running RAW Throughput Benchmark: 10 Queues ALL HOT (100,000 messages total)..."
	NATS_URL=$(NATS_URL) \
	NATS_REPLICAS=$(NATS_REPLICAS) \
	TOTAL_QUEUES=10 \
	WARM_QUEUES=0 \
	HOT_QUEUES=10 \
	WARM_MESSAGES=0 \
	HOT_MESSAGES=10000 \
	PRODUCER_THREADS=8 \
	CONSUMER_THREADS=8 \
	SIMULATE_CRASH=false \
	mvn compile exec:java

latency-benchmark: docker-up
	@echo "==> Running Latency Microbenchmark..."
	NATS_URL=$(NATS_URL) NATS_REPLICAS=$(NATS_REPLICAS) mvn compile exec:java -Dexec.mainClass="com.example.nats.benchmark.LatencyBenchmark"

scheduled-test: docker-up
	@echo "==> Running Scheduled Delivery Unit & Delta Integration Tests..."
	mvn test -Dtest=ScheduledDeliveryTest

scheduled-demo: docker-up
	@echo "==> Running Scheduled Delivery Demo (DELAY_SECONDS=$(DELAY_SECONDS))..."
	NATS_URL=$(NATS_URL) DELAY_SECONDS=$(DELAY_SECONDS) mvn compile exec:java -Dexec.mainClass="com.example.nats.benchmark.ScheduledDeliveryDemo"

dedup-test: docker-up
	@echo "==> Running NATS JetStream Message Deduplication Test (Idempotent Publishing)..."
	mvn test -Dtest=DeduplicationTest

dlq-test: docker-up
	@echo "==> Running Dead Letter Queue (DLQ) & Poison Pill Isolation Test..."
	mvn test -Dtest=DeadLetterQueueTest

clean:
	@echo "==> Cleaning target directory..."
	mvn clean
