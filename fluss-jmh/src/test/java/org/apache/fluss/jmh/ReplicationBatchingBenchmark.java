/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.jmh;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.netty.server.RequestsMetrics;
import org.apache.fluss.server.metrics.group.TabletServerMetricGroup;
import org.apache.fluss.server.tablet.TabletServer;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataTypes;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import static org.apache.fluss.testutils.DataTestUtils.row;

/**
 * Benchmark reproducing PR #5210's replication setup (2 TabletServers, RF=2, acks=-1, 256 buckets)
 * to measure the impact of {@code log.replica.fetch.min-bytes} and {@code
 * log.replica.fetch.linger-time} across idle, low-QPS hot-bucket, and high-throughput workloads.
 */
public class ReplicationBatchingBenchmark {
    private static final String DATABASE = "benchmark_db";
    private static final String TABLE_NAME = "replication_benchmark";
    private static final int BUCKETS = 256;
    private static final int PAYLOAD_SIZE_BYTES = 300;

    /** Runs the benchmark matrix and prints measurements. */
    public static void main(String[] args) throws Exception {
        long warmupMs = Long.parseLong(System.getProperty("bench.warmup.ms", "1000"));
        long measureMs = Long.parseLong(System.getProperty("bench.measure.ms", "3000"));
        List<ConfigCase> cases =
                Arrays.asList(
                        new ConfigCase("1b", 0L),
                        new ConfigCase("4kb", 500L),
                        new ConfigCase("16kb", 5L),
                        new ConfigCase("32kb", 5L),
                        new ConfigCase("16kb", 10L));
        System.out.printf(
                "ReplicationBatchingBenchmark warmup=%dms measure=%dms%n", warmupMs, measureMs);
        System.out.println(
                "config | workload | rpc/s | KiB/s | avgPayloadB | expires | p50ms | p95ms | p99ms");
        for (ConfigCase configCase : cases) {
            runCase(configCase, warmupMs, measureMs);
        }
    }

    private static void runCase(ConfigCase configCase, long warmupMs, long measureMs)
            throws Exception {
        Configuration clusterConf = new Configuration();
        clusterConf.set(
                ConfigOptions.LOG_REPLICA_FETCH_MIN_BYTES, MemorySize.parse(configCase.minBytes));
        clusterConf.set(
                ConfigOptions.LOG_REPLICA_FETCH_LINGER_TIME,
                Duration.ofMillis(configCase.lingerMs));
        clusterConf.setInt(ConfigOptions.DEFAULT_REPLICATION_FACTOR, 2);
        FlussClusterExtension cluster =
                FlussClusterExtension.builder()
                        .setNumOfTabletServers(2)
                        .setClusterConf(clusterConf)
                        .build();
        cluster.start();
        try {
            Configuration clientConf = cluster.getClientConfig();
            clientConf.setString(ConfigOptions.CLIENT_WRITER_ACKS.key(), "all");
            clientConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ZERO);
            Connection conn = ConnectionFactory.createConnection(clientConf);
            String label = configCase.label();
            try {
                Admin admin = conn.getAdmin();
                admin.createDatabase(DATABASE, DatabaseDescriptor.EMPTY, false).get();
                TableDescriptor descriptor =
                        TableDescriptor.builder()
                                .schema(
                                        Schema.newBuilder()
                                                .column("id", DataTypes.BIGINT())
                                                .column("payload", DataTypes.STRING())
                                                .build())
                                .distributedBy(BUCKETS)
                                .property(ConfigOptions.TABLE_REPLICATION_FACTOR.key(), "2")
                                .build();
                TablePath tablePath = TablePath.of(DATABASE, TABLE_NAME);
                admin.createTable(tablePath, descriptor, false).get();
                // Allow followers to start fetching before measuring.
                Thread.sleep(1500L);

                WorkloadResult idle = measureIdle(cluster, measureMs);
                printResult(label, "C-idle", idle);

                WorkloadResult a100 =
                        measureWrites(
                                cluster, clientConf, tablePath, 100, 1, warmupMs, measureMs, false);
                printResult(label, "A-100/s", a100);

                WorkloadResult a500 =
                        measureWrites(
                                cluster, clientConf, tablePath, 500, 1, warmupMs, measureMs, false);
                printResult(label, "A-500/s", a500);

                WorkloadResult b5000 =
                        measureWrites(
                                cluster, clientConf, tablePath, 5000, 4, warmupMs, measureMs, true);
                printResult(label, "B-5000/s", b5000);
            } finally {
                conn.close();
            }
        } finally {
            cluster.close();
        }
    }

    private static WorkloadResult measureIdle(FlussClusterExtension cluster, long measureMs)
            throws Exception {
        CounterSnapshot before = snapshot(cluster);
        long start = System.nanoTime();
        Thread.sleep(measureMs);
        long end = System.nanoTime();
        CounterSnapshot after = snapshot(cluster);
        double elapsedSec = (end - start) / 1_000_000_000.0;
        return new WorkloadResult(
                (after.followerFetches - before.followerFetches) / elapsedSec,
                (after.bytesOut - before.bytesOut) / elapsedSec,
                after.followerExpires - before.followerExpires,
                new long[0]);
    }

    private static WorkloadResult measureWrites(
            FlussClusterExtension cluster,
            Configuration baseClientConf,
            TablePath tablePath,
            int putsPerSecond,
            int producerCount,
            long warmupMs,
            long measureMs,
            boolean roundRobinBuckets)
            throws Exception {
        Configuration clientConf = new Configuration(baseClientConf);
        clientConf.setString(ConfigOptions.CLIENT_WRITER_ACKS.key(), "all");
        clientConf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ZERO);
        if (roundRobinBuckets) {
            clientConf.set(
                    ConfigOptions.CLIENT_WRITER_BUCKET_NO_KEY_ASSIGNER,
                    ConfigOptions.NoKeyAssigner.ROUND_ROBIN);
        }

        final List<Connection> connections = new ArrayList<>();
        final List<AppendWriter> writers = new ArrayList<>();
        for (int i = 0; i < producerCount; i++) {
            Connection c = ConnectionFactory.createConnection(clientConf);
            Table t = c.getTable(tablePath);
            connections.add(c);
            writers.add(t.newAppend().createWriter());
        }

        final String payload = fixedPayload(PAYLOAD_SIZE_BYTES);
        final AtomicBoolean stop = new AtomicBoolean(false);
        final AtomicBoolean record = new AtomicBoolean(false);
        final List<Long> latencies = Collections.synchronizedList(new ArrayList<Long>());
        final AtomicLong errors = new AtomicLong();
        final AtomicInteger inFlight = new AtomicInteger();
        final long intervalNanos = (long) (1_000_000_000.0 * producerCount / putsPerSecond);
        final List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < producerCount; i++) {
            final int producerIndex = i;
            final AppendWriter writer = writers.get(i);
            Thread thread =
                    new Thread(
                            () -> {
                                long next = System.nanoTime();
                                long seq = 0;
                                while (!stop.get()) {
                                    long now = System.nanoTime();
                                    if (next > now) {
                                        LockSupport.parkNanos(next - now);
                                        if (stop.get()) {
                                            break;
                                        }
                                    }
                                    now = System.nanoTime();
                                    if (next < now - intervalNanos * 10) {
                                        next = now;
                                    }
                                    next += intervalNanos;
                                    long start = System.nanoTime();
                                    boolean shouldRecord = record.get();
                                    inFlight.incrementAndGet();
                                    long rowId = producerIndex * 10_000_000L + seq++;
                                    writer.append(row(rowId, payload))
                                            .whenComplete(
                                                    (result, error) -> {
                                                        long latency = System.nanoTime() - start;
                                                        if (error != null) {
                                                            errors.incrementAndGet();
                                                        } else if (shouldRecord) {
                                                            latencies.add(latency);
                                                        }
                                                        inFlight.decrementAndGet();
                                                    });
                                }
                            },
                            "bench-producer-" + i);
            threads.add(thread);
            thread.start();
        }

        Thread.sleep(warmupMs);
        CounterSnapshot before = snapshot(cluster);
        long measureStart = System.nanoTime();
        record.set(true);
        Thread.sleep(measureMs);
        record.set(false);
        long measureEnd = System.nanoTime();
        CounterSnapshot after = snapshot(cluster);

        stop.set(true);
        long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (inFlight.get() > 0 && System.nanoTime() < drainDeadline) {
            Thread.sleep(10L);
        }
        for (Thread thread : threads) {
            thread.join(5000L);
        }
        for (Connection c : connections) {
            c.close();
        }

        double elapsedSec = (measureEnd - measureStart) / 1_000_000_000.0;
        long[] latencyArray;
        synchronized (latencies) {
            latencyArray = new long[latencies.size()];
            for (int i = 0; i < latencies.size(); i++) {
                latencyArray[i] = latencies.get(i);
            }
        }
        Arrays.sort(latencyArray);
        System.out.printf("  writes=%d errors=%d%n", latencyArray.length, errors.get());
        return new WorkloadResult(
                (after.followerFetches - before.followerFetches) / elapsedSec,
                (after.bytesOut - before.bytesOut) / elapsedSec,
                after.followerExpires - before.followerExpires,
                latencyArray);
    }

    private static CounterSnapshot snapshot(FlussClusterExtension cluster) {
        long followerFetches = 0;
        long bytesOut = 0;
        long followerExpires = 0;
        for (TabletServer tabletServer : cluster.getTabletServers()) {
            Optional<RequestsMetrics.Metrics> metrics =
                    tabletServer.getRequestsMetrics().getMetrics("fetchLogFollower");
            if (metrics.isPresent()) {
                followerFetches += metrics.get().getRequestsCount().getCount();
            }
            TabletServerMetricGroup group = tabletServer.getReplicaManager().getServerMetricGroup();
            bytesOut += group.replicationBytesOut().getCount();
            followerExpires += group.delayedFetchFromFollowerExpireCount().getCount();
        }
        return new CounterSnapshot(followerFetches, bytesOut, followerExpires);
    }

    private static void printResult(String label, String workload, WorkloadResult result) {
        double rpcPerSec = result.followerFetchesPerSecond;
        double kibPerSec = result.bytesOutPerSecond / 1024.0;
        double avgPayload = rpcPerSec > 0 ? result.bytesOutPerSecond / rpcPerSec : 0.0;
        System.out.printf(
                "%s | %s | %.2f | %.1f | %.0f | %d | %.2f | %.2f | %.2f%n",
                label,
                workload,
                rpcPerSec,
                kibPerSec,
                avgPayload,
                result.followerExpires,
                percentileMillis(result.latencyNanos, 50),
                percentileMillis(result.latencyNanos, 95),
                percentileMillis(result.latencyNanos, 99));
    }

    private static double percentileMillis(long[] sortedNanos, int percentile) {
        if (sortedNanos.length == 0) {
            return 0.0;
        }
        int index = (int) Math.ceil(percentile / 100.0 * sortedNanos.length) - 1;
        index = Math.max(0, Math.min(index, sortedNanos.length - 1));
        return sortedNanos[index] / 1_000_000.0;
    }

    private static String fixedPayload(int sizeBytes) {
        char[] chars = new char[sizeBytes];
        Arrays.fill(chars, 'x');
        return new String(chars);
    }

    private static final class ConfigCase {
        private final String minBytes;
        private final long lingerMs;

        private ConfigCase(String minBytes, long lingerMs) {
            this.minBytes = minBytes;
            this.lingerMs = lingerMs;
        }

        private String label() {
            return minBytes + "," + lingerMs + "ms";
        }
    }

    private static final class CounterSnapshot {
        private final long followerFetches;
        private final long bytesOut;
        private final long followerExpires;

        private CounterSnapshot(long followerFetches, long bytesOut, long followerExpires) {
            this.followerFetches = followerFetches;
            this.bytesOut = bytesOut;
            this.followerExpires = followerExpires;
        }
    }

    private static final class WorkloadResult {
        private final double followerFetchesPerSecond;
        private final double bytesOutPerSecond;
        private final long followerExpires;
        private final long[] latencyNanos;

        private WorkloadResult(
                double followerFetchesPerSecond,
                double bytesOutPerSecond,
                long followerExpires,
                long[] latencyNanos) {
            this.followerFetchesPerSecond = followerFetchesPerSecond;
            this.bytesOutPerSecond = bytesOutPerSecond;
            this.followerExpires = followerExpires;
            this.latencyNanos = latencyNanos;
        }
    }
}
