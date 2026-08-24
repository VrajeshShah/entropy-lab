# ==============================================================================
# Stage 1: Build Stage (Java 25 + Maven)
# ==============================================================================
FROM eclipse-temurin:25-jdk AS builder

WORKDIR /build

# Install Maven
RUN apt-get update && apt-get install -y --no-install-recommends maven && rm -rf /var/lib/apt/lists/*

# Cache Maven dependencies
COPY pom.xml .
RUN mvn dependency:go-offline -B

# Copy source code and package executable shaded/fat JAR
COPY src ./src
RUN mvn clean package -DskipTests -B

# ==============================================================================
# Stage 2: Minimal Production Runtime Stage (Java 25 JRE/JDK)
# ==============================================================================
FROM eclipse-temurin:25-jre

# Create non-root application user for security
RUN groupadd -g 10001 appgroup && \
    useradd -u 10001 -g appgroup -s /bin/sh -d /app appuser

WORKDIR /app

# Copy shaded fat JAR from build stage
COPY --from=builder /build/target/nats-distributed-queue.jar /app/app.jar

# Set ownership
RUN chown -R appuser:appgroup /app

# Switch to non-root user
USER appuser:appgroup

# Production Environment Defaults
ENV NATS_URL="nats://localhost:4222" \
    NATS_REPLICAS=1 \
    JAVA_OPTS="--enable-preview -XX:+UseZGC -XX:+ZGenerational -Xms256m -Xmx2g"

# Run the Fair Round-Robin Distributed Queue Application
ENTRYPOINT ["sh", "-c", "exec java ${JAVA_OPTS} -jar /app/app.jar \"$@\"", "--"]
