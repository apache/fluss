---
title: Monitor Metrics
sidebar_position: 3
---

# Monitor Metrics

Fluss has built a metrics system to measure the behaviours of cluster and table, like the active CoordinatorServer, 
the number of table, the bytes written, the number of records written, etc.

Fluss supports different metric types: **Counters**, **Gauges**, **Histograms**, and **Meters**.

- `Gauge`: Provides a value of any type at a point in time.
- `Counter`: Used to count values by incrementing and decrementing.
- `Histogram`: Measure the statistical distribution of a set of values including the min, max, mean, standard deviation and percentile. Built-in histograms only consider samples from the last five minutes; see [Histograms](metric-reporters.md#histograms).
- `Meter`: The gauge exports the meter's rate.

Fluss client also has supported built-in metrics to measure operations of **write to**, **read from** fluss cluster, 
which can be bridged to Flink use Flink connector standard metrics.

## Scope

Every metric is assigned an identifier and a set of key-value pairs under which the metric will be reported.

The identifier is delimited by `metrics.scope.delimiter`. Currently, the `metrics.scope.delimiter` is not configurable, 
it determined by the metric reporter. Take prometheus as example, the scope will delimited by `_`, so the scope like `A_B_C`, 
while Fluss metrics will always begin with `fluss`, as `fluss_A_B_C`.

The key-value pairs are called **variables** and are used to filter metrics. There are no restrictions on the 
number of order of variables. Variables are case-sensitive.

## Reporter

For information on how to set up Fluss's metric reporters please take a look at the [Metric Reporters](metric-reporters.md) page.

## Metrics List

By default, Fluss provides **cluster state** metrics, **table state** metrics, and bridging to
**Flink connector** standard metrics. This section is a reference of all these metrics.

The tables below generally feature 5 columns:

* The "Scope" column describes which scope format is used to generate the system scope.
  For example, if the cell contains `tabletserver` then the scope format for `fluss_tabletserver` is used.
  If the cell contains multiple values, separated by a slash, then the metrics are reported multiple
  times for different entities, like for both `tabletserver` and `coordinator`.

* The (optional)"Infix" column describes which infix is appended to the scope.

* The "Metrics" column lists the names of all metrics that are registered for the given scope and infix.

* The "Description" column provides information as to what a given metric is measuring.

* The "Type" column describes which metric type is used for the measurement.

Thus, in order to infer the metric identifier:

1. Take the "fluss_" first.
2. Take the scope-format based on the "Scope" column
3. Append the value in the "Infix" column if present, and account for the `metrics.scope.delimiter` setting
4. Append metric name.
5. One metric for prometheus will be like `fluss_tabletserver_status_JVM_CPU_load`

### CPU

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="2"><strong>coordinator/tabletserver</strong></th>
      <td rowspan="2">status_JVM_CPU</td>
      <td>load</td>
      <td>The recent CPU usage of the JVM.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>time</td>
      <td>The CPU time used by the JVM.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

### Memory

The memory-related metrics require Oracle's memory management (also included in OpenJDK's Hotspot implementation) to be in place.
Some metrics might not be exposed when using other JVM implementations (e.g. IBM's J9).

<table class="table table-bordered">                               
  <thead>                                                          
    <tr>                                                           
      <th class="text-left">Scope</th>
      <th class="text-left">Infix</th>
      <th class="text-left">Metrics</th>
      <th class="text-left">Description</th>
      <th class="text-left">Type</th>               
    </tr>                                                          
  </thead>                                                         
  <tbody>                                                          
    <tr>                                                           
      <th rowspan="17"><strong>coordinator/tabletserver</strong></th>
      <td rowspan="15">status_JVM_memory</td>
      <td>heap_used</td>
      <td>The amount of heap memory currently used (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>heap_committed</td>
      <td>The amount of heap memory guaranteed to be available to the JVM (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>heap_max</td>
      <td>The maximum amount of heap memory that can be used for memory management (in bytes). <br/>
      This value might not be necessarily equal to the maximum value specified through -Xmx or
      the equivalent Fluss configuration parameter. Some GC algorithms allocate heap memory that won't
      be available to the user code and, therefore, not being exposed through the heap metrics.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>nonHeap_used</td>
      <td>The amount of non-heap memory currently used (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>nonHeap_committed</td>
      <td>The amount of non-heap memory guaranteed to be available to the JVM (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>nonHeap_max</td>
      <td>The maximum amount of non-heap memory that can be used for memory management (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>metaspace_used</td>
      <td>The amount of memory currently used in the Metaspace memory pool (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>metaspace_committed</td>
      <td>The amount of memory guaranteed to be available to the JVM in the Metaspace memory pool (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>metaspace_max</td>
      <td>The maximum amount of memory that can be used in the Metaspace memory pool (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>direct_count</td>
      <td>The number of buffers in the direct buffer pool.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>direct_memoryUsed</td>
      <td>The amount of memory used by the JVM for the direct buffer pool (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>direct_totalCapacity</td>
      <td>The total capacity of all buffers in the direct buffer pool (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>mapped_count</td>
      <td>The number of buffers in the mapped buffer pool.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>mapped_memoryUsed</td>
      <td>The amount of memory used by the JVM for the mapped buffer pool (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>mapped_totalCapacity</td>
      <td>The number of buffers in the mapped buffer pool (in bytes).</td>
      <td>Gauge</td>
    </tr>
  </tbody>                                                         
</table>

### Threads
<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="1"><strong>coordinator/tabletserver</strong></th>
      <td rowspan="1">status_JVM_threads</td>
      <td>count</td>
      <td>The total number of live threads.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

### GarbageCollection
<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="3"><strong>coordinator/tabletserver</strong></th>
      <td rowspan="3">status_JVM_GC</td>
      <td>&lt;Collector/all&gt;_count</td>
      <td>The total number of collections that have occurred for the given (or all) collector.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>&lt;Collector/all&gt;_time</td>
      <td>The total time spent performing garbage collection for the given (or all) collector.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>&lt;Collector/all&gt;_timeMsPerSecond</td>
      <td>The time (in milliseconds) spent garbage collecting per second for the given (or all) collector.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

### Netty

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="4"><strong>coordinator/tabletserver/client</strong></th>
      <td rowspan="4">netty</td>
      <td>usedDirectMemory</td>
      <td>The number of bytes of direct memory used by netty.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>numDirectArenas</td>
      <td>The number of direct arenas in netty.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>numAllocationsPerSecond</td>
      <td>The number of allocations done via the arena per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>numHugeAllocationsPerSecond</td>
      <td>The number of huge allocations done via the arena per second.</td>
      <td>Meter</td>
    </tr>
  </tbody>
</table>

### TLS

The server reports these metrics for each listener in `security.ssl.enabled.listeners`, labeled with <code>listener</code>. The client reports them when `client.security.ssl.enabled` is true. A handshake counts as failed when it ends with a TLS error, including a handshake timeout and a peer that does not speak TLS. A connection that closes during the handshake without a TLS error, such as a TCP health check, does not count.

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="3"><strong>coordinator/tabletserver</strong></th>
      <td rowspan="3">tls_listener</td>
      <td>handshakeFailures</td>
      <td>The number of failed TLS handshakes on the listener.</td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>handshakeSuccesses</td>
      <td>The number of completed TLS handshakes on the listener.</td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>certificateDaysToExpiry</td>
      <td>The days until the server certificate expires, rounded up. The certificate comes from <code>security.ssl.keystore.path</code> or <code>security.ssl.certificate.path</code>. If the chain holds several certificates, the one that expires first counts. A value of 0 or less means that the certificate has expired. The value is updated when the server reloads its certificate.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <th rowspan="2"><strong>client</strong></th>
      <td rowspan="2">tls</td>
      <td>handshakeFailures</td>
      <td>The number of failed TLS handshakes of the client. With TLS 1.3 and mTLS, a server that rejects the client certificate does so after the client completed its handshake. Such a connection counts as one success and one failure.</td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>handshakeSuccesses</td>
      <td>The number of completed TLS handshakes of the client.</td>
      <td>Counter</td>
    </tr>
  </tbody>
</table>

### Coordinator Server

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
       <th rowspan="28"><strong>coordinator</strong></th>
      <td style={{textAlign: 'center', verticalAlign: 'middle' }} rowspan="11">-</td>
      <td>activeCoordinatorCount</td>
      <td>The number of active CoordinatorServer (only leader) in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>aliveCoordinatorCount</td>
      <td>The number of alive (including leader and standby) CoordinatorServer in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>activeTabletServerCount</td>
      <td>The number of active TabletServer in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>offlineBucketCount</td>
      <td>The total number of offline buckets in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>tableCount</td>
      <td>The total number of tables in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>bucketCount</td>
      <td>The total number of buckets in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>partitionCount</td>
      <td>The total number of partitions in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>kvSnapshotLeaseCount</td>
      <td>The total number of kv snapshot leases in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>leasedKvSnapshotCount</td>
      <td>The total number of leased kv snapshots in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>replicasToDeleteCount</td>
      <td>The total number of replicas in the progress to be deleted in this cluster.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>pendingLeaderActivationCount</td>
      <td>The number of buckets currently waiting for the leader-activation acknowledgement from the target tablet server. A non-zero, sustained value blocks the cluster-health API from reporting GREEN and will hold the readiness gate during a rolling upgrade; if it stays non-zero indefinitely it indicates a stuck activation that requires investigation.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="3">event</td>
      <td>eventQueueSize</td>
      <td>The number of events currently waiting to be processed in the coordinator event queue. This metric is labeled with <code>event_type</code> to distinguish between different types of coordinator events.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>eventQueueTimeMs</td>
      <td>The time that an event spent waiting in the queue to be processed.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td>eventProcessingTimeMs</td>
      <td>The time that an event took to be processed by the coordinator event processor. This metric is labeled with <code>event_type</code> to distinguish between different types of coordinator events.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td rowspan="1">physicalStorage</td>
      <td>remoteKvSize</td>
      <td>The physical storage size of remote KV store.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td rowspan="2">table</td>
      <td>bucketCount</td>
      <td>The number of buckets of each table.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>partitionCount</td>
      <td>The number of partitions of each table.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td rowspan="2">table_bucket</td>
      <td>numKvSnapshots</td>
      <td>The number of kv snapshots of each table bucket.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>allKvSnapshotSize</td>
      <td>All kv snapshot size of each table bucket.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="2">lakeTiering</td>
      <td>pendingTablesCount</td>
      <td>The number of tables waiting to be tiered.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>runningTablesCount</td>
      <td>The number of tables currently being tiered.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="8">lakeTiering_table</td>
      <td>freshness</td>
      <td>The user-configured data freshness interval (in milliseconds) for this table.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>tierLag</td>
      <td>Time in milliseconds since the last successful tiering operation for this table. For newly registered tables that have never completed a tiering round, the lag is measured from the time the table was registered.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>tieredTimestamp</td>
      <td>The epoch timestamp (in milliseconds) of the last successful tiering operation for this table. For newly registered tables that have never completed a tiering round, this is the time the table was registered.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>tierDuration</td>
      <td>Duration in milliseconds of the last tiering operation for this table.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>failuresTotal</td>
      <td>The total number of tiering failures for this table.</td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>fileSize</td>
      <td>Cumulative total file size (in bytes) of the lake table after the last tiering round. Returns -1 if no tiering has completed yet.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>recordCount</td>
      <td>Cumulative total record count of the lake table after the last tiering round. Returns -1 if no tiering has completed yet.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>pendingTime</td>
      <td>How long (in milliseconds) the table has been waiting in the pending queue for tiering. Returns 0 when the table is not currently pending.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

#### Rebalance Metrics

Rebalance metrics use the `coordinator` scope with no additional infix or per-table/per-bucket labels.
They are registered when the coordinator server starts and remain registered across leadership changes.
Gauges report 0 on standby. On the active coordinator, they describe the most recently registered
rebalance. Finished bucket counts include only outcomes observed in the current leader term, remain
available after completion or cancellation within that term, and are cleared when the next rebalance
is registered. Recovering a previously finished rebalance leaves these counts at 0 because per-bucket
completion and failure outcomes are not persisted.
Counters accumulate across rebalances and leader terms within the same coordinator process. They
retain their values on standby and reset when the coordinator server restarts, not on leadership
changes. These are per-process counts, not a cluster-wide total transferred between coordinators.
Recovering a previously finished rebalance does not increment the counters; a recovered unfinished
rebalance is counted by the coordinator that observes its completion.

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="10"><strong>coordinator</strong></th>
      <td style={{textAlign: 'center', verticalAlign: 'middle' }} rowspan="10">-</td>
      <td>rebalanceInProgress</td>
      <td>1 while a rebalance is running; otherwise 0.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rebalanceBucketsPending</td>
      <td>Number of unfinished buckets, including running buckets and buckets awaiting reconciliation after a timeout.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rebalanceBucketsCompleted</td>
      <td>Number of buckets observed to complete successfully by this leader in the most recently registered rebalance.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rebalanceBucketsFailed</td>
      <td>Number of buckets observed to fail by this leader in the most recently registered rebalance, excluding timeouts.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rebalanceBucketsTimedOut</td>
      <td>Number of unfinished buckets currently timed out or awaiting recovery reconciliation. This count falls as reconciliation resolves those buckets.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rebalanceDurationMs</td>
      <td>Elapsed milliseconds since the running rebalance was registered on this leader; 0 when idle.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rebalanceInflightBucketDurationMs</td>
      <td>Elapsed milliseconds for the longest-running bucket in the running set; 0 when no bucket is running. Timed-out buckets awaiting reconciliation are excluded.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rebalancesCompletedTotal</td>
      <td>Number of rebalances observed by this coordinator process to reach the final status <code>COMPLETED</code>, including empty plans, across all its leader terms.</td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>rebalancesFailedTotal</td>
      <td>Number of rebalances observed by this coordinator process to reach the final status <code>FAILED</code>, across all its leader terms. A soft timeout alone does not count as a failure.</td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>rebalancesCanceledTotal</td>
      <td>Number of rebalances observed by this coordinator process to reach the final status <code>CANCELED</code>, across all its leader terms.</td>
      <td>Counter</td>
    </tr>
  </tbody>
</table>

### Tablet Server

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="39"><strong>tabletserver</strong></th>
      <td style={{textAlign: 'center', verticalAlign: 'middle' }} rowspan="27">-</td>
      <td>messagesInPerSecond</td>
      <td>The number of messages written per second to this server.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <td>bytesInPerSecond</td>
      <td>The number of bytes written per second to this server.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>bytesOutPerSecond</td>
      <td>The number of bytes read per second from this server.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>replicationBytesInPerSecond</td>
      <td>The bytes of data write into follower replica for data sync.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>replicationBytesOutPerSecond</td>
      <td>The bytes of data read from leader replica for data sync.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>leaderCount</td>
      <td>The total number of leader replicas in this TabletServer.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>replicaCount</td>
      <td>The total number of replicas (include follower replicas) in this TabletServer.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>writerIdCount</td>
      <td>The writer id count</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>delayedWriteCount</td>
      <td>The delayed write count in this TabletServer.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>delayedFetchCount</td>
      <td>The delayed fetch log operation count in this TabletServer.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>delayedWriteExpiresPerSecond</td>
      <td>The delayed write operation expire count per second in this TabletServer.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>delayedFetchFromFollowerExpiresPerSecond</td>
      <td>The delayed fetch log operation from follower expire count per second in this TabletServer.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>delayedFetchFromClientExpiresPerSecond</td>
      <td>The delayed fetch log operation from client expire count per second in this TabletServer.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>underMinIsr</td>
      <td>The count of buckets who is under min isr in this server.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>underReplicated</td>
      <td>The count of buckets who is under replication factor in this server.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>atMinIsr</td>
      <td>The count of buckets who is at min isr in this server.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>isrExpandsPerSecond</td>
      <td>The number of isr expands per second.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <td>isrShrinksPerSecond</td>
      <td>The number of isr shrinks per second.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <td>failedIsrUpdatesPerSecond</td>
      <td>The failed isr updates per second.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <td>logFlushPerSecond</td>
      <td>The log flush count per second.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <td>logFlushLatencyMs</td>
      <td>The log flush latency in ms.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td>kvFlushPerSecond</td>
      <td>The kv pre-write buffer flush to underlying RocksDB count per second.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <td>kvFlushLatencyMs</td>
      <td>The kv pre-write buffer flush to underlying RocksDB latency in ms.</td>
      <td>Histogram</td>
    </tr>
     <tr>
      <td>preWriteBufferTruncateAsDuplicatedPerSecond</td>
      <td>The number of kv pre-write buffer truncate due to the batch duplicated per second.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <td>preWriteBufferTruncateAsErrorPerSecond</td>
      <td>The number of kv pre-write buffer truncate due to the error happened when writing cdc to log per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>kvWalMemoryPoolUsage</td>
      <td>Memory currently allocated from the server-wide WAL memory pool for primary key tables in this server (in bytes). The pool capacity is configured by <code>server.buffer.memory-size</code>.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>kvWalMemoryPoolCapacity</td>
      <td>Total capacity of the server-wide WAL memory pool for primary key tables in this server (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="4">historical</td>
      <td>inflightRequests</td>
      <td>The number of accepted historical requests that have not completed.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>lookupCacheDiskSize</td>
      <td>The current historical lookup cache footprint on local disk, in bytes.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>lookupCacheTableCount</td>
      <td>The number of table lookupers currently retained in the historical lookup cache.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>lookupCacheFileCapacityEvictions</td>
      <td>The cumulative number of lookup files evicted to enforce the shared TabletServer disk budget. Expiration, replacement, and explicit invalidation are excluded.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="2">logicalStorage</td>
      <td>logSize</td>
      <td>The logical storage size of log managed by this TabletServer.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>kvSize</td>
      <td>The logical storage size of kv managed by this TabletServer.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="2">physicalStorage</td>
      <td>localSize</td>
      <td>The physical local storage size of this TabletServer.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>remoteLogSize</td>
      <td>The physical remote log size managed by this TabletServer.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="4">user</td>
      <td>bytesIn</td>
      <td>The total number of bytes written to this server labeled with <code>user</code> name and <code>database</code> name and <code>table</code> name. </td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>bytesOut</td>
      <td>The total number of bytes read from this server labeled with <code>user</code> name and <code>database</code> name and <code>table</code> name. </td>
      <td>Counter</td>
    </tr>
     <tr>
      <td>bytesInPerSecond</td>
      <td>The number of bytes written per second to this server labeled with <code>user</code>.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>bytesOutPerSecond</td>
      <td>The number of bytes read per second from this server labeled with <code>user</code>.</td>
      <td>Meter</td>
    </tr>
  </tbody>
</table>

### Request

<table class="table table-bordered">
  <thead>
    <tr>
     <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="2"><strong>coordinator</strong></th>
      <td rowspan="1">request</td>
      <td>requestQueueSize</td>
      <td>The CoordinatorServer node network waiting queue size.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="1">request_processor_index</td>
      <td>requestQueueSize</td>
      <td>The CoordinatorServer node network waiting queue size labeled with <code>processor_index</code>.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <th rowspan="12">tabletserver</th>
      <td rowspan="1">request</td>
      <td>requestQueueSize</td>
      <td>The TabletServer node network waiting queue size.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="1">request_processor_index</td>
      <td>requestQueueSize</td>
      <td>The TabletServer node network waiting queue size labeled with <code>processor_index</code>.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="9">
          request_produceLog
          request_putKv
          request_historicalPutKv
          request_lookup
          request_historicalLookup
          request_prefixLookup
          request_metadata
          request_fetchLogClient
          request_fetchLogFollower
          request_listOffsetsClient
          request_listOffsetsFollower
          request_limitScan
          request_scanKv
          request_tableStats
          request_notifyLeaderAndIsr
          request_stopReplica
          request_kafka_produce
          request_kafka_metadata
      </td>
      <td>requestsPerSecond</td>
      <td>The total number of requests processed per second for each request type.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>errorsPerSecond</td>
      <td>The number of failed requests per second for each request type. A Fluss RPC counts once when the whole request fails. A Kafka Produce or Metadata request counts once if it fails or its response contains an error.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>requestBytes</td>
      <td>Size of requests for each request type.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td>totalTimeMs</td>
      <td>The total time it takes for each request type, it's requestQueueTimeMs + requestProcessTimeMs + responseSendTimeMs.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td>requestProcessTimeMs</td>
      <td>Time from request dequeue until the response future completes, including asynchronous waits such as delayed writes.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td>requestSyncProcessTimeUs</td>
      <td>Time a request occupies a TabletServer request worker, from dequeue through synchronous processing and request-buffer release. Includes failed requests but excludes later asynchronous waits.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td>requestSyncProcessTimeUsSum</td>
      <td>Cumulative request worker occupancy in microseconds for each request type. Use its increase over an interval to compare worker time consumed by request types.</td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>requestQueueTimeMs</td>
      <td>The wait time spent by the request in the network waiting queue for each request type.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td>responseSendTimeMs</td>
      <td>Time to send the response	for each request type.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td rowspan="1">request_error</td>
      <td>errorsPerSecond</td>
      <td>The number of errors per second by Fluss RPC request type and <code>error</code> name. A failed RPC counts once. A successful RPC counts each non-<code>NONE</code> error in its bucket or scan results, so the sum can exceed the request type's aggregate <code>errorsPerSecond</code>. A series appears when the error first occurs.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <th rowspan="6">client</th>
      <td rowspan="6">request</td>
      <td>bytesInPerSecond</td>
      <td>The data bytes return from another server per second.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>bytesOutPerSecond</td>
      <td>The data bytes send from client to another server per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>requestsPerSecond</td>
      <td>The requests count send from this client to another server per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>responsesPerSecond</td>
      <td>The responses count return from another server per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>requestLatencyMs</td>
      <td>The request latency.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>requestsInFlight</td>
      <td>The in flight requests count send from client to another server.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

### Table/Bucket

<table class="table table-bordered">
  <thead>
    <tr>
     <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="41"><strong>tabletserver</strong></th>
      <td rowspan="22">table</td>
      <td>messagesInPerSecond</td>
      <td>The number of messages written per second to this table.</td>
      <td>Meter</td>
    </tr>
     <tr>
      <td>bytesInPerSecond</td>
      <td>The number of bytes written per second to this table.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>bytesOutPerSecond</td>
      <td>The number of bytes read per second from this table.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>totalProduceLogRequestsPerSecond</td>
      <td>The number of produce log requests to write log to this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>failedProduceLogRequestsPerSecond</td>
      <td>The number of failed produce log requests to write log to this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>totalFetchLogRequestsPerSecond</td>
      <td>The number of fetch log requests to read log from this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>failedFetchLogRequestsPerSecond</td>
      <td>The number of failed fetch log requests to read log from this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>totalPutKvRequestsPerSecond</td>
      <td>The number of put kv requests to put kv to this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>failedPutKvRequestsPerSecond</td>
      <td>The number of failed put kv requests to put kv to this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>totalLookupRequestsPerSecond</td>
      <td>The number of lookup requests to lookup value by key from this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>failedLookupRequestsPerSecond</td>
      <td>The number of failed lookup requests to lookup value by key from this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>totalLimitScanRequestsPerSecond</td>
      <td>The number of limit scan requests to scan records with limit from this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>failedLimitScanRequestsPerSecond</td>
      <td>The number of failed limit scan requests to scan records with limit from this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>totalPrefixLookupRequestsPerSecond</td>
      <td>The number of prefix lookup requests to lookup value by prefix key from this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>failedPrefixLookupRequestsPerSecond</td>
      <td>The number of failed prefix lookup requests to lookup value by prefix key from this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>remoteLogCopyBytesPerSecond</td>
      <td>The bytes of log data copied to remote per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>remoteLogCopyRequestsPerSecond</td>
      <td>The number of remote log copy requests to copy local log to remote per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>remoteLogCopyErrorPerSecond</td>
      <td>The number of error remote log copy requests to copy local log to remote per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>remoteLogDeleteRequestsPerSecond</td>
      <td>The number of delete remote log requests to delete remote log after log ttl per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>remoteLogDeleteErrorPerSecond</td>
      <td>The number of failed delete remote log requests to delete remote log after log ttl per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>remoteKvCopyBytesPerSecond</td>
      <td>The bytes of kv snapshot data uploaded to remote per second for this table. Only available for primary key tables.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td rowspan="6">table_historical</td>
      <td>totalPutKvRequestsPerSecond</td>
      <td>The number of historical put kv requests to this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>failedPutKvRequestsPerSecond</td>
      <td>The number of historical put kv requests that failed unexpectedly for this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>totalLookupRequestsPerSecond</td>
      <td>The number of historical lookup requests to this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>failedLookupRequestsPerSecond</td>
      <td>The number of historical lookup requests that failed unexpectedly for this table per second.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>lakeLookupsPerSecond</td>
      <td>The number of historical lake point lookups performed for this table per second, labeled with <code>lookup_file_downloaded</code>.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>lakeLookupTimeMs</td>
      <td>The time spent on a historical lake point lookup, in milliseconds, labeled with <code>lookup_file_downloaded</code>.</td>
      <td>Histogram</td>
    </tr>
     <tr>
      <td rowspan="3">table_bucket_log</td>
      <td>numSegments</td>
      <td>The number of segments in local storage for this table bucket.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>startOffset</td>
      <td>The start offset in local storage for this table bucket.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>endOffset</td>
      <td>The end offset in local storage for this table bucket.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td rowspan="3">table_bucket_lakeTiering</td>
      <td>pendingRecords</td>
      <td>The number of records lag between the latest log record and the latest tiered lake log record for this table bucket. Returns -1 if row count is disabled (WAL mode or v0.9 old table) and no tiering has completed.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>timestampLag</td>
      <td>The timestamp lag between the latest log record and the latest tiered lake log record for this table bucket, in milliseconds.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>pendingRecordsLag</td>
      <td>The elapsed time, in milliseconds, since the oldest committed record in this table bucket became pending for lake tiering. Returns 0 when no committed records are pending lake tiering.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="4">table_bucket_remoteLog</td>
      <td>numSegments</td>
      <td>The number of segments in remote storage for this table bucket.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>startOffset</td>
      <td>The start offset in remote storage for this table bucket.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>endOffset</td>
      <td>The end offset in remote storage for this table bucket.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>size</td>
      <td>The number of bytes written per second to this table.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>table_bucket_physicalStorage</td>
      <td>localLogSize</td>
      <td>The physical size, in bytes, of all local log segments for this table bucket on this TabletServer. The metric is reported for both leader and follower replicas and includes the partition and bucket variables. Sum it by partition or table, and across TabletServers, to obtain the corresponding local log footprint including replication.</td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td rowspan="2">table_bucket_logicalStorage</td>
      <td>logSize</td>
      <td>The logical storage size of log for this table bucket. </td>
      <td>Gauge</td>
    </tr>
     <tr>
      <td>kvSize</td>
      <td>The logical storage size of kv for this table bucket.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

For <code>lakeLookupsPerSecond</code> and <code>lakeLookupTimeMs</code>,
<code>lookup_file_downloaded="true"</code> means that the lookup downloaded at least one local
lookup file; <code>false</code> means that it did not download a local lookup file.

### RocksDB

RocksDB metrics provide insights into the performance and health of the underlying RocksDB storage engine used by Fluss. These metrics are categorized into table-level metrics (aggregated from all buckets of a table) and server-level metrics (aggregated from all tables in a server).

#### Table-level RocksDB Latency and Instance State

Each TabletServer shares one native Statistics object among all RocksDB instances of a table. Latency percentiles describe the combined samples, and write stall time is cumulative across these RocksDB instances. A low-volume slow bucket can be hidden by faster buckets in the combined P99. L0 file counts and pending indicators still use the maximum across live RocksDB instance properties. The shared statistics retain counters and histogram samples from closed RocksDB instances while any RocksDB instance of the table remains open. They are released after the last RocksDB instance closes; reopening then starts fresh statistics.

Since Fluss 1.1, the latency P99 and cumulative write stall metrics use the names below. The four historical `...Max` names remain as **deprecated aliases** throughout Fluss 1.x and will be removed in Fluss 2.0. From 1.1, these aliases report the shared table statistics, not the maximum bucket values reported in 1.0. Existing dashboards retain their metric names, but alert thresholds and interpretations must be reviewed. A P99 reported by one TabletServer is not a cluster-wide table P99; taking the maximum or average across TabletServers does not produce that percentile.

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="7"><strong>tabletserver</strong></th>
      <td rowspan="7">table</td>
      <td>rocksdbWriteStallMicrosTotal<br /><strong>Deprecated alias:</strong> rocksdbWriteStallMicrosMax</td>
      <td>Cumulative write stall time across all RocksDB instances of this table on this TabletServer (in microseconds), collected by shared Statistics. Concurrent stalls can overlap.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbGetLatencyMicrosP99<br /><strong>Deprecated alias:</strong> rocksdbGetLatencyMicrosMax</td>
      <td>P99 of the combined native DB_GET samples from all RocksDB instances of this table on this TabletServer (in microseconds). Samples accumulate since the shared Statistics object was created or reset. This is not the maximum bucket P99 or RPC latency.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbWriteLatencyMicrosP99<br /><strong>Deprecated alias:</strong> rocksdbWriteLatencyMicrosMax</td>
      <td>P99 of the combined native DB_WRITE samples from all RocksDB instances of this table on this TabletServer (in microseconds), accumulated since shared Statistics creation or reset. This is not the maximum bucket P99.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbNumFilesAtLevel0Max</td>
      <td>Maximum number of L0 files across all buckets of this table. A high number of L0 files indicates compaction pressure and may impact read performance.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbFlushPendingMax</td>
      <td>Maximum flush pending indicator across all buckets of this table. A value greater than 0 indicates that some buckets have pending flush operations.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbCompactionPendingMax</td>
      <td>Maximum compaction pending indicator across all buckets of this table. A value greater than 0 indicates that some buckets have pending compaction operations.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbCompactionTimeMicrosP99<br /><strong>Deprecated alias:</strong> rocksdbCompactionTimeMicrosMax</td>
      <td>P99 of the combined native COMPACTION_TIME samples from all RocksDB instances of this table on this TabletServer (in microseconds), accumulated since shared Statistics creation or reset. This is not the maximum bucket P99.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

#### Table-level RocksDB Metrics (Sum Aggregation)

These metrics use Sum aggregation to show the total value across all buckets of a table, providing an overall view of table-level I/O and storage operations.

Block cache hits and misses count this table's own lookups, even when <code>kv.rocksdb.shared-block-cache.size</code> makes the cache shared by the whole server. When <code>kv.rocksdb.block.cache-index-and-filter-blocks</code> is false (the default), table readers hold unpartitioned index and filter blocks outside the cache, so the index and filter counters stay near 0; partitions of partitioned indexes and filters are still counted.

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="11"><strong>tabletserver</strong></th>
      <td rowspan="11">table</td>
      <td>rocksdbBytesReadTotal</td>
      <td>Total bytes read across all buckets of this table. This includes both user reads and internal reads (e.g., compaction reads).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBytesWrittenTotal</td>
      <td>Total bytes written across all buckets of this table. This includes both user writes and internal writes (e.g., compaction writes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbFlushBytesWrittenTotal</td>
      <td>Total flush bytes written across all buckets of this table. This represents the amount of data flushed from memtable to persistent storage.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbCompactionBytesReadTotal</td>
      <td>Total compaction bytes read across all buckets of this table. This represents the amount of data read during compaction operations.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbCompactionBytesWrittenTotal</td>
      <td>Total compaction bytes written across all buckets of this table. This represents the amount of data written during compaction operations.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBlockCacheDataHitTotal</td>
      <td>Total data block lookups of this table served by the block cache.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBlockCacheDataMissTotal</td>
      <td>Total data block lookups of this table that missed the block cache.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBlockCacheIndexHitTotal</td>
      <td>Total index block lookups of this table served by the block cache.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBlockCacheIndexMissTotal</td>
      <td>Total index block lookups of this table that missed the block cache.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBlockCacheFilterHitTotal</td>
      <td>Total filter block lookups of this table served by the block cache.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBlockCacheFilterMissTotal</td>
      <td>Total filter block lookups of this table that missed the block cache.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

#### Server-level RocksDB Metrics

These metrics provide a server-wide view of RocksDB resource usage. In [managed mode](../configuration.md#managed-rocksdb-memory), capacity metrics describe targets and thresholds, while usage metrics describe charges and reservations.

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="6"><strong>tabletserver</strong></th>
      <td style={{textAlign: 'center', verticalAlign: 'middle' }} rowspan="6">-</td>
      <td>rocksdbMemoryUsageTotal</td>
      <td>Estimated RocksDB memory usage on this TabletServer (in bytes). In managed mode, this is the sum of per-DB memtable estimates plus <code>max(0, rocksdbSharedBlockCacheUsage - rocksdbSharedWriteBufferUsage)</code> so memtables are not counted twice; the shared cache charge already includes managed table reader reservations. In legacy mode, the estimate includes memtables, table readers, and block caches, with any shared block cache counted once.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbSharedBlockCacheUsage</td>
      <td>Memory usage of the shared RocksDB block cache (in bytes). In managed mode, this includes cached blocks as well as write buffer, table reader, file metadata, and supported filter construction reservations. Reports 0 when the shared cache is disabled or managed mode has no KV replicas opening or holding a local RocksDB instance.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbSharedBlockCacheCapacity</td>
      <td>Soft capacity of the shared RocksDB block cache (in bytes). In managed mode, this is the current capacity target contributed by KV replicas opening or holding a local RocksDB instance (capped at the effective server maximum). Reports 0 when the shared cache is disabled or managed mode has no KV replicas opening or holding a local RocksDB instance.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbSharedBlockCachePinnedUsage</td>
      <td>Pinned charge in the shared block cache (in bytes). In managed mode, this can include pinned top-level index and filter blocks, pinned metadata partitions of eligible L0 SSTs, and held reservation entries. Reports 0 when the shared cache is disabled or managed mode has no KV replicas opening or holding a local RocksDB instance.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbSharedWriteBufferUsage</td>
      <td>Approximate memory charged to the shared RocksDB write buffer manager (in bytes). This is a logical accounting value, not process RSS or a hard memory bound. In managed mode, this is the write buffer reservation charged inside <code>rocksdbSharedBlockCacheUsage</code>. Reports 0 when the shared write buffer manager is disabled or managed mode has no KV replicas opening or holding a local RocksDB instance. <code>rocksdbMemoryUsageTotal</code> already includes per-DB memtable estimates in both modes, so adding this metric to that total would count memtable memory twice.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbSharedWriteBufferCapacity</td>
      <td>Flush threshold of the shared RocksDB write buffer manager (in bytes). In managed mode, it is derived from <code>rocksdbSharedBlockCacheCapacity</code> and <code>kv.rocksdb.managed-memory.write-buffer.flush-threshold-ratio</code>. Reports 0 when the manager is disabled or managed mode has no KV replicas opening or holding a local RocksDB instance.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

#### Table-level RocksDB Memory Metrics (Sum Aggregation)

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="6"><strong>tabletserver</strong></th>
      <td rowspan="6">table</td>
      <td>rocksdbMemTableMemoryUsageTotal</td>
      <td>Total memtable memory usage across all buckets of this table (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbMemTableUnFlushedMemoryUsageTotal</td>
      <td>Total unflushed memtable memory usage across all buckets of this table (in bytes).</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbTableReadersMemoryUsageTotal</td>
      <td>Estimated table reader memory across all buckets of this table (in bytes). In managed mode, this remains a diagnostic metric; table reader memory is already charged to <code>rocksdbSharedBlockCacheUsage</code> and is not added again to <code>rocksdbMemoryUsageTotal</code>.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBlockCacheMemoryUsageTotal</td>
      <td>Total block cache memory usage across all buckets of this table (in bytes). Reports 0 with a shared cache, including in managed mode. See <code>rocksdbSharedBlockCacheUsage</code> for shared cache usage at server scope.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>rocksdbBlockCachePinnedUsageTotal</td>
      <td>Total pinned memory in block cache across all buckets of this table (in bytes). Reports 0 with a shared cache, including in managed mode. See <code>rocksdbSharedBlockCachePinnedUsage</code> for shared pinned usage at server scope.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

### Index Replication

The `indexReplication` group aggregates local source bucket leaders for each index on a TabletServer.
The `index` and `index_visibility` labels identify the index and its visibility mode.

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="7"><strong>tabletserver</strong></th>
      <td rowspan="4">table.indexReplication</td>
      <td>completedBytesPerSecond</td>
      <td>Bytes per second credited as replication advances for this index.</td>
      <td>Meter</td>
    </tr>
    <tr>
      <td>requestLatencyMs</td>
      <td>Latency of PutIndex requests in milliseconds, including failures and timeouts.</td>
      <td>Histogram</td>
    </tr>
    <tr>
      <td>maxLagOffsets</td>
      <td>Largest gap between a source bucket's WAL high watermark and the acknowledged index offset.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>maxNoProgressTimeMs</td>
      <td>Longest time in milliseconds that a lagging source has gone without progress. The timer resets on progress and clears when caught up.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td rowspan="3"></td>
      <td>indexReplicationBufferUsageRatio</td>
      <td>Fraction of the TabletServer's index replication buffer budget in use.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>indexReplicationRetriesTotal</td>
      <td>Total number of index replication retries on this TabletServer.</td>
      <td>Counter</td>
    </tr>
    <tr>
      <td>indexReplicationMaxSyncLagOffsets</td>
      <td>Maximum lag in WAL offsets across synchronous indexes on this TabletServer.</td>
      <td>Gauge</td>
    </tr>
  </tbody>
</table>

### KV Backpressure

KV backpressure metrics report the cooperative backpressure signal computed by primary-key tables on top of RocksDB. These metrics are aggregated from all buckets of a table and expose two core signals: peak intensity and cumulative hard rejections.

<table class="table table-bordered">
  <thead>
    <tr>
      <th class="text-left" style={{width: '30pt'}}>Scope</th>
      <th class="text-left" style={{width: '150pt'}}>Infix</th>
      <th class="text-left" style={{width: '80pt'}}>Metrics</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '40pt'}}>Type</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <th rowspan="2"><strong>tabletserver</strong></th>
      <td rowspan="2">table</td>
      <td>kvBackpressureMaxPressure</td>
      <td>Maximum normalized backpressure value across all buckets of this table, in <code>[0, 1)</code>. A value approaching <code>1</code> indicates the hottest bucket is close to the storage engine's hard-rejection trigger.</td>
      <td>Gauge</td>
    </tr>
    <tr>
      <td>kvBackpressureRejectionsTotal</td>
      <td>Total number of write requests rejected with <code>StorageBackpressureException</code> on this table since process start.</td>
      <td>Counter</td>
    </tr>
  </tbody>
</table>

### Flink connector standard metrics

When using Flink to read and write, Fluss has implemented some key standard Flink connector metrics 
to measure the source latency and output of sink, see [FLIP-33: Standardize Connector Metrics](https://cwiki.apache.org/confluence/display/FLINK/FLIP-33%3A+Standardize+Connector+Metrics). 
Flink source / sink metrics implemented are listed here.

How to Use Flink Metrics, you can see [Flink Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/#system-metrics) for more details.

#### Source Metrics

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style={{width: '225pt'}}>Metrics Name</th>
      <th class="text-left" style={{width: '165pt'}}>Level</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '70pt'}}>Type</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>currentEmitEventTimeLag</td>
            <td>Flink Source Operator</td>
            <td>Time difference between sending the record out of source and file creation.</td>
            <td>Gauge</td>
        </tr>
        <tr>
            <td>currentFetchEventTimeLag</td>
            <td>Flink Source Operator</td>
            <td>Time difference between reading the data file and file creation.</td>
            <td>Gauge</td>
        </tr>
        <tr>
            <td>pendingRecords</td>
            <td>Flink Source Operator</td>
            <td>The number of log records that are available after the current source fetch offset. Only the streaming log part is counted, snapshot and lake records are excluded.</td>
            <td>Gauge</td>
        </tr>
    </tbody>
</table>

#### Sink Metrics

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style={{width: '225pt'}}>Metrics Name</th>
      <th class="text-left" style={{width: '165pt'}}>Level</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '70pt'}}>Type</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>numBytesOut</td>
            <td>Table</td>
            <td>The total number of output bytes.</td>
            <td>Counter</td>
        </tr>
        <tr>
            <td>numBytesOutPerSecond</td>
            <td>Table</td>
            <td>The output bytes per second.</td>
            <td>Meter</td>
        </tr>
        <tr>
            <td>numRecordsOut</td>
            <td>Table</td>
            <td>The total number of output records.</td>
            <td>Counter</td>
        </tr>
        <tr>
            <td>numRecordsOutPerSecond</td>
            <td>Table</td>
            <td>The output records per second.</td>
            <td>Meter</td>
        </tr>
    </tbody>
</table>

### Tiering Service Metrics

These metrics are exposed by the Flink-based tiering source when running the Lake Tiering Service.
All metrics are registered under the `fluss.tieringService` metric group, as a child of the Flink `SourceReaderMetricGroup` for reader metrics or `SplitEnumeratorMetricGroup` for enumerator metrics.

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style={{width: '225pt'}}>Metrics Name</th>
      <th class="text-left" style={{width: '165pt'}}>Level</th>
      <th class="text-left" style={{width: '300pt'}}>Description</th>
      <th class="text-left" style={{width: '70pt'}}>Type</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>readBytes</td>
            <td>Flink Source Operator</td>
            <td>The cumulative bytes read from Fluss records since the tiering job started. For the snapshot path, this measures per-record BinaryRow size; for the log path, this measures batch-level byte size from log fetches.</td>
            <td>Counter</td>
        </tr>
        <tr>
            <td>readBytesPerSecond</td>
            <td>Flink Source Operator</td>
            <td>The read throughput rate in bytes per second, derived from the readBytes counter using a 60-second sliding window.</td>
            <td>Meter</td>
        </tr>
        <tr>
            <td>readersAwaitingSplitRatio</td>
            <td>Flink Source Enumerator</td>
            <td>The current ratio (0–1) of readers tracked by the enumerator as waiting for a split to the source parallelism.</td>
            <td>Gauge</td>
        </tr>
    </tbody>
</table>

:::tip
A tiering round that fails to commit is retried in the next round without failing the tiering job, so a table whose commits keep failing stops advancing in the lake while the job looks healthy.
To alert on it, use the `lakeTiering_table` metrics of the [Coordinator Server](#coordinator-server): `tierLag` keeps growing while a table cannot complete a round, for example beyond a multiple of its `freshness`, and `failuresTotal` counts its failed rounds.
:::
