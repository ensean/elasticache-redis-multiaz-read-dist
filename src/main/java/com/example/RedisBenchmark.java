package com.example;

import io.lettuce.core.ReadFrom;
import io.lettuce.core.RedisURI;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.SslOptions;
import io.lettuce.core.cluster.ClusterClientOptions;
import io.lettuce.core.cluster.ClusterTopologyRefreshOptions;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.cluster.api.async.RedisAdvancedClusterAsyncCommands;
import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class RedisBenchmark {
    
    private static final int WARMUP_REQUESTS = 1000;
    private static final long BENCHMARK_DURATION_MS = 5 * 60 * 1000; // 5 minutes
    private static final long PAUSE_BETWEEN_BENCHMARKS_MS = 60 * 1000; // 1 minute
    private static final int CONCURRENT_THREADS = 10;
    
    public static void main(String[] args) {
        String redisEndpoint = System.getenv().getOrDefault("REDIS_ENDPOINT", "localhost:6379");
        boolean useTls = Boolean.parseBoolean(System.getenv().getOrDefault("REDIS_TLS", "true"));
        String authToken = System.getenv("REDIS_AUTH_TOKEN"); // Optional AUTH token
        
        System.out.println("=== Redis Cluster Benchmark ===");
        System.out.println("Endpoint: " + redisEndpoint);
        System.out.println("TLS Enabled: " + useTls);
        System.out.println("Auth Token: " + (authToken != null ? "***" : "none"));
        System.out.println();
        
        // Test 1: Connection Test
        testConnection(redisEndpoint, useTls, authToken);
        
        // Test 2: Benchmark with replica load balancing
        benchmarkReplicaLoadBalancing(redisEndpoint, useTls, authToken);
        
        // Pause between benchmarks
        System.out.println("--- Pausing for 1 minute between benchmarks ---");
        try {
            Thread.sleep(PAUSE_BETWEEN_BENCHMARKS_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        System.out.println();
        
        // Test 3: Benchmark with in-region replica reads
        benchmarkInRegionReplicaReads(redisEndpoint, useTls, authToken);
    }
    
    private static void testConnection(String endpoint, boolean useTls, String authToken) {
        System.out.println("--- Test 1: Connection Test ---");
        RedisClusterClient client = null;
        StatefulRedisClusterConnection<String, String> connection = null;
        
        try {
            client = createClusterClient(endpoint, useTls, authToken);
            connection = client.connect();
            connection.setReadFrom(ReadFrom.UPSTREAM);
            RedisAdvancedClusterCommands<String, String> commands = connection.sync();
            
            // Test basic operations
            commands.set("test:connection", "success");
            String value = commands.get("test:connection");
            
            System.out.println("✓ Connection successful");
            System.out.println("✓ Write/Read test: " + value);
            System.out.println("✓ Cluster nodes: " + connection.getPartitions().size());
            System.out.println();
            
        } catch (Exception e) {
            System.err.println("✗ Connection failed: " + e.getMessage());
            e.printStackTrace();
        } finally {
            closeResources(connection, client);
        }
    }
    
    private static void benchmarkReplicaLoadBalancing(String endpoint, boolean useTls, String authToken) {
        System.out.println("--- Test 2: Replica Load Balancing Benchmark ---");
        System.out.println("ReadFrom Strategy: ANY_REPLICA (round-robin across all replicas)");
        
        RedisClusterClient client = null;
        StatefulRedisClusterConnection<String, String> connection = null;
        
        try {
            client = createClusterClient(endpoint, useTls, authToken);
            connection = client.connect();
            // Use ANY_REPLICA for better load distribution across all replicas
            connection.setReadFrom(ReadFrom.ANY_REPLICA);
            
            System.out.println("✓ ReadFrom set to: " + connection.getReadFrom());
            
            // Populate test data
            try {
                populateTestData(connection);
            } catch (ExecutionException | InterruptedException e) {
                throw new RuntimeException("Failed to populate test data", e);
            }
            
            // Run benchmark
            BenchmarkResult result = runBenchmark(connection, "replica-balanced");
            
            System.out.println("Results:");
            System.out.println("  Total requests: " + result.totalRequests);
            System.out.println("  Duration: " + String.format("%.2f", result.durationMs / 1000.0) + " seconds");
            System.out.println("  Throughput: " + String.format("%.2f", result.requestsPerSecond) + " req/s");
            System.out.println("  Avg latency: " + String.format("%.2f", result.avgLatencyMs) + " ms");
            System.out.println("  Min latency: " + result.minLatencyMs + " ms");
            System.out.println("  Max latency: " + result.maxLatencyMs + " ms");
            System.out.println();
            
        } catch (Exception e) {
            System.err.println("✗ Benchmark failed: " + e.getMessage());
            e.printStackTrace();
        } finally {
            closeResources(connection, client);
        }
    }
    
    private static void benchmarkInRegionReplicaReads(String endpoint, boolean useTls, String authToken) {
        System.out.println("--- Test 3: In-Region Replica Reads Benchmark ---");
        System.out.println("ReadFrom Strategy: NEAREST (prefers lowest latency nodes)");
        
        RedisClusterClient client = null;
        StatefulRedisClusterConnection<String, String> connection = null;
        
        try {
            client = createClusterClient(endpoint, useTls, authToken);
            connection = client.connect();
            connection.setReadFrom(ReadFrom.NEAREST);
            
            System.out.println("✓ ReadFrom set to: " + connection.getReadFrom());
            
            // Run benchmark
            BenchmarkResult result = runBenchmark(connection, "in-region");
            
            System.out.println("Results:");
            System.out.println("  Total requests: " + result.totalRequests);
            System.out.println("  Duration: " + String.format("%.2f", result.durationMs / 1000.0) + " seconds");
            System.out.println("  Throughput: " + String.format("%.2f", result.requestsPerSecond) + " req/s");
            System.out.println("  Avg latency: " + String.format("%.2f", result.avgLatencyMs) + " ms");
            System.out.println("  Min latency: " + result.minLatencyMs + " ms");
            System.out.println("  Max latency: " + result.maxLatencyMs + " ms");
            System.out.println();
            
        } catch (Exception e) {
            System.err.println("✗ Benchmark failed: " + e.getMessage());
            e.printStackTrace();
        } finally {
            closeResources(connection, client);
        }
    }
    
    private static RedisClusterClient createClusterClient(String endpoint, boolean useTls, String authToken) {
        // Build Redis URI with TLS support
        RedisURI.Builder uriBuilder = RedisURI.builder();
        
        String[] hostPort = endpoint.split(":");
        uriBuilder.withHost(hostPort[0]);
        uriBuilder.withPort(hostPort.length > 1 ? Integer.parseInt(hostPort[1]) : 6379);
        
        if (useTls) {
            uriBuilder.withSsl(true);
            uriBuilder.withVerifyPeer(true); // Verify server certificate
        }
        
        if (authToken != null && !authToken.isEmpty()) {
            uriBuilder.withPassword(authToken.toCharArray());
        }
        
        RedisURI redisUri = uriBuilder.build();
        RedisClusterClient client = RedisClusterClient.create(redisUri);
        
        // Configure SSL options
        SslOptions sslOptions = SslOptions.builder()
                .jdkSslProvider()
                .build();
        
        ClusterTopologyRefreshOptions topologyRefreshOptions = ClusterTopologyRefreshOptions.builder()
                .enablePeriodicRefresh(Duration.ofSeconds(30))
                .enableAllAdaptiveRefreshTriggers()
                .build();
        
        ClusterClientOptions clientOptions = ClusterClientOptions.builder()
                .topologyRefreshOptions(topologyRefreshOptions)
                .sslOptions(sslOptions)
                .build();
        
        client.setOptions(clientOptions);
        
        return client;
    }
    
    private static void populateTestData(StatefulRedisClusterConnection<String, String> connection) 
            throws InterruptedException, ExecutionException {
        System.out.println("Populating test data...");
        long startTime = System.currentTimeMillis();
        
        // Generate a ~2KB value (2048 characters)
        StringBuilder valueBuilder = new StringBuilder(2048);
        String basePattern = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        for (int i = 0; i < 2048; i++) {
            valueBuilder.append(basePattern.charAt(i % basePattern.length()));
        }
        String largeValue = valueBuilder.toString();
        
        // Use async commands for parallel writes
        RedisAdvancedClusterAsyncCommands<String, String> asyncCommands = connection.async();
        asyncCommands.setAutoFlushCommands(false); // Enable command batching
        
        List<RedisFuture<String>> futures = new ArrayList<>();
        int totalKeys = 80*1024;
        
        // Queue all SET commands
        for (int i = 0; i < totalKeys; i++) {
            RedisFuture<String> future = asyncCommands.set("benchmark:key:" + i, largeValue + "-" + i);
            futures.add(future);
        }
        
        // Flush all commands at once (pipelining)
        asyncCommands.flushCommands();
        
        // Wait for all operations to complete
        for (RedisFuture<String> future : futures) {
            future.get();
        }
        
        asyncCommands.setAutoFlushCommands(true); // Re-enable auto-flush
        
        long duration = System.currentTimeMillis() - startTime;
        System.out.println("✓ Test data populated (" + totalKeys + " keys, ~2KB each) in " + duration + "ms");
    }
    
    private static BenchmarkResult runBenchmark(
            StatefulRedisClusterConnection<String, String> connection, 
            String testName) throws InterruptedException, ExecutionException {
        
        RedisAdvancedClusterCommands<String, String> commands = connection.sync();
        
        // Warmup
        System.out.println("Warming up (" + WARMUP_REQUESTS + " requests)...");
        for (int i = 0; i < WARMUP_REQUESTS; i++) {
            commands.get("benchmark:key:" + (i % 100));
        }
        
        // Benchmark - run for 5 minutes
        System.out.println("Running benchmark for 5 minutes with " + CONCURRENT_THREADS + " threads...");
        
        ExecutorService executor = Executors.newFixedThreadPool(CONCURRENT_THREADS);
        AtomicLong totalRequests = new AtomicLong(0);
        AtomicLong totalLatency = new AtomicLong(0);
        AtomicLong minLatency = new AtomicLong(Long.MAX_VALUE);
        AtomicLong maxLatency = new AtomicLong(0);
        AtomicLong errorCount = new AtomicLong(0);
        
        List<Future<Void>> futures = new ArrayList<>();
        long startTime = System.currentTimeMillis();
        long endTime = startTime + BENCHMARK_DURATION_MS;
        
        // Start threads that run until time expires
        for (int t = 0; t < CONCURRENT_THREADS; t++) {
            futures.add(executor.submit(() -> {
                RedisAdvancedClusterCommands<String, String> threadCommands = connection.sync();
                int keyIndex = 0;
                
                while (System.currentTimeMillis() < endTime) {
                    try {
                        long reqStart = System.nanoTime();
                        threadCommands.get("benchmark:key:" + (keyIndex % 100));
                        long reqEnd = System.nanoTime();
                        
                        long latency = (reqEnd - reqStart) / 1_000_000; // Convert to ms
                        totalLatency.addAndGet(latency);
                        totalRequests.incrementAndGet();
                        
                        // Update min/max
                        minLatency.updateAndGet(current -> Math.min(current, latency));
                        maxLatency.updateAndGet(current -> Math.max(current, latency));
                        
                        keyIndex++;
                    } catch (Exception e) {
                        errorCount.incrementAndGet();
                    }
                }
                return null;
            }));
        }
        
        // Wait for all threads to complete
        for (Future<Void> future : futures) {
            future.get();
        }
        
        long actualEndTime = System.currentTimeMillis();
        executor.shutdown();
        
        long durationMs = actualEndTime - startTime;
        long requests = totalRequests.get();
        double avgLatencyMs = requests > 0 ? (double) totalLatency.get() / requests : 0;
        double requestsPerSecond = (double) requests / durationMs * 1000;
        
        if (errorCount.get() > 0) {
            System.out.println("⚠ Errors encountered: " + errorCount.get());
        }
        
        return new BenchmarkResult(
                (int) requests,
                durationMs,
                requestsPerSecond,
                avgLatencyMs,
                minLatency.get(),
                maxLatency.get()
        );
    }
    
    private static void closeResources(
            StatefulRedisClusterConnection<String, String> connection,
            RedisClusterClient client) {
        if (connection != null) {
            connection.close();
        }
        if (client != null) {
            client.shutdown();
        }
    }
    
    private static class BenchmarkResult {
        final int totalRequests;
        final long durationMs;
        final double requestsPerSecond;
        final double avgLatencyMs;
        final long minLatencyMs;
        final long maxLatencyMs;
        
        BenchmarkResult(int totalRequests, long durationMs, double requestsPerSecond,
                       double avgLatencyMs, long minLatencyMs, long maxLatencyMs) {
            this.totalRequests = totalRequests;
            this.durationMs = durationMs;
            this.requestsPerSecond = requestsPerSecond;
            this.avgLatencyMs = avgLatencyMs;
            this.minLatencyMs = minLatencyMs;
            this.maxLatencyMs = maxLatencyMs;
        }
    }
}
