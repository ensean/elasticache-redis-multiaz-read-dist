# Redis Cluster Benchmark

Java 17 application to test and benchmark AWS ElastiCache Redis with cluster mode enabled.

## Features

1. **Connection Test** - Verifies connectivity to Redis cluster
2. **Replica Load Balancing** - Benchmarks read requests distributed across replicas
3. **In-Region Replica Reads** - Benchmarks reads from nearest/lowest-latency replicas

## Prerequisites

- Java 17+
- Maven 3.6+
- AWS ElastiCache Redis cluster with cluster mode enabled

## Configuration

Set the Redis configuration via environment variables:

```bash
export REDIS_ENDPOINT="your-cluster.cache.amazonaws.com:6379"
export REDIS_TLS="true"  # Enable TLS (default: true)
export REDIS_AUTH_TOKEN="your-auth-token"  # Optional AUTH token
```

Defaults:
- `REDIS_ENDPOINT`: `localhost:6379`
- `REDIS_TLS`: `true`
- `REDIS_AUTH_TOKEN`: none

## Build

```bash
mvn clean package
```

## Run

```bash
mvn exec:java
```

Or with custom configuration:

```bash
REDIS_ENDPOINT="your-cluster.cache.amazonaws.com:6379" \
REDIS_TLS="true" \
REDIS_AUTH_TOKEN="your-auth-token" \
mvn exec:java
```

## Read Strategies

- **REPLICA_PREFERRED**: Reads from replicas when available, falls back to primary
- **NEAREST**: Reads from the node with lowest latency (best for in-region optimization)

## Benchmark Parameters

- Warmup: 1,000 requests
- Benchmark: 10,000 requests
- Concurrent threads: 10

Modify these constants in `RedisBenchmark.java` as needed.


## screenshots
![](images/image.png)
