---
title: Rebalance
sidebar_position: 2
---
# Rebalance

## Overview

Fluss provides cluster rebalancing capabilities to redistribute buckets across TabletServers based on workload and cluster topology changes. Rebalancing helps maintain optimal resource utilization and ensures balanced load distribution across the cluster.

Rebalancing primarily occurs in the following scenarios:
- **Scaling Down**: Offline existing TabletServers from the cluster
- **Scaling Up**: Adding new TabletServers to the cluster
- **Load Balancing**: Routine adjustments for load imbalance across TabletServers

## When to Rebalance

You should consider triggering a rebalance operation in these situations:

1. **Server Decommissioning**: Before removing a TabletServer from the cluster permanently
2. **Server Maintenance**: Before temporarily taking a TabletServer offline for upgrades or maintenance
3. **Cluster Expansion**: After adding new TabletServers to distribute load to the new nodes
4. **Load Imbalance**: When monitoring shows uneven distribution of replicas or leaders across TabletServers

## Rebalance Workflow

A typical rebalance workflow consists of the following steps:

### 1. Tag Servers (Optional but Recommended)

Before rebalancing, tag TabletServers that need special handling:

```java
import org.apache.fluss.cluster.rebalance.ServerTag;

// Mark a server for permanent decommissioning
admin.addServerTag(Collections.singletonList(0), ServerTag.PERMANENT_OFFLINE).get();

// Mark servers for temporary maintenance
admin.addServerTag(Arrays.asList(1, 2), ServerTag.TEMPORARY_OFFLINE).get();
```

Server tags help the rebalance algorithm make informed decisions:
- **PERMANENT_OFFLINE**: All buckets on these servers will be migrated away
- **TEMPORARY_OFFLINE**: Buckets may be temporarily migrated, with possibility to return after maintenance

### 2. Trigger Rebalance

Initiate a rebalance operation with specified optimization goals:

```java
import org.apache.fluss.cluster.rebalance.GoalType;

// Trigger rebalance with rack-aware and replica distribution goals (recommended for multi-rack deployments)
List<GoalType> goals = Arrays.asList(
    GoalType.RACK_AWARE,
    GoalType.REPLICA_DISTRIBUTION
);
String rebalanceId = admin.rebalance(goals).get();
System.out.println("Rebalance started with ID: " + rebalanceId);

// Trigger rebalance with multiple goals in priority order
List<GoalType> multipleGoals = Arrays.asList(
    GoalType.RACK_AWARE,
    GoalType.TABLE_REPLICA_DISTRIBUTION,
    GoalType.REPLICA_DISTRIBUTION,
    GoalType.TABLE_LEADER_DISTRIBUTION,
    GoalType.LEADER_DISTRIBUTION
);
String rebalanceId = admin.rebalance(multipleGoals).get();
```

Available rebalance goals:
- **RACK_AWARE**: Ensures replicas of the same bucket are distributed across different racks. This goal is essential for high availability in multi-rack deployments, as it prevents data loss when an entire rack fails.
- **TABLE_REPLICA_DISTRIBUTION**: Ensures replicas of each table are near balanced across TabletServers. Use this before cluster-wide replica balancing for hot tables or after cluster expansion.
- **REPLICA_DISTRIBUTION**: Ensures the number of replicas on each TabletServer is near balanced
- **TABLE_LEADER_DISTRIBUTION**: Ensures leaders of each table are near balanced across TabletServers. It first transfers leadership between existing replicas and moves leader replicas only when necessary.
- **LEADER_DISTRIBUTION**: Ensures the number of leader replicas on each TabletServer is near balanced

:::tip Goal Priority
Goals are processed in the order specified. When using `RACK_AWARE`, always place it first to ensure subsequent goals respect rack constraints. For table-aware balancing, use `RACK_AWARE`, `TABLE_REPLICA_DISTRIBUTION`, `REPLICA_DISTRIBUTION`, `TABLE_LEADER_DISTRIBUTION`, then `LEADER_DISTRIBUTION`. If `RACK_AWARE` is not first, replica movements may violate rack awareness requirements.
:::

### Balance Guarantees

The distribution goals aim for a per-server tolerance window rather than equal counts. Currently,
the margin is calculated as `m = (1.10 - 1) * 0.9` (approximately 9%). For an average count `a` over
alive TabletServers, the window is `[floor(a * (1 - m)), ceil(a * (1 + m))]`, using floating-point
arithmetic. Table-level goals calculate this average separately for each
table; cluster-level goals use the total count across all tables. Replica distribution counts both
leaders and followers, while leader distribution counts only leaders. These are best-effort targets:
replica placement, rack awareness, or higher-priority goals can prevent reaching the window.

For example, a table with eight buckets has eight leaders. Across eight alive TabletServers, its
leader window is `[0, 2]`. With two racks of four servers and a replication factor of two, each bucket
can have one replica in each rack while the leader counts are `[2, 2, 2, 2]` in one rack and
`[0, 0, 0, 0]` in the other. If each server holds two replicas, both table-level goals are already
within their windows, and the combination produces no balancing actions. The existing cluster-level
goals behave the same way when this is the only table.

`RACK_AWARE` constrains replica placement for each bucket; it does not impose leader counts per rack.
Combining it with table-level distribution goals therefore does not guarantee one leader per server
or four leaders per rack in this example.

### 3. Monitor Progress

Track the rebalance operation using the returned rebalance ID:

```java
import org.apache.fluss.cluster.rebalance.RebalanceProgress;
import org.apache.fluss.cluster.rebalance.RebalanceStatus;

// Query specific rebalance progress
Optional<RebalanceProgress> progress = admin.listRebalanceProgress(rebalanceId).get();

if (progress.isPresent()) {
    RebalanceProgress p = progress.get();
    System.out.println("Rebalance ID: " + p.rebalanceId());
    System.out.println("Status: " + p.status());
    System.out.println("Progress: " + (p.progress() * 100) + "%");
    
    // Check if rebalance is complete
    if (p.status() == RebalanceStatus.COMPLETED) {
        System.out.println("Rebalance completed successfully!");
        System.out.println("Took " + (p.completedAtMs() - p.startedAtMs())
                + " ms (approximate; timestamps are wall-clock and may span a coordinator failover)");
    }
}

// Query the most recent rebalance progress (if rebalanceId is not provided)
Optional<RebalanceProgress> latestProgress = admin.listRebalanceProgress(null).get();
```

Rebalance statuses:
- **NOT_STARTED**: The rebalance has been created but not yet started
- **REBALANCING**: The rebalance is currently in progress
- **COMPLETED**: The rebalance has successfully completed, or its table/partition was deleted while the task was pending or being reconciled
- **FAILED**: The rebalance has failed, for example because a bucket migration was given up on after its target servers stayed unavailable for too long. The affected buckets may be left with an intermediate assignment. A subsequent rebalance uses the table's configured replication factor to plan the target assignment and removes excess intermediate replicas during execution. Unavailable servers are included as sources to evacuate, not as destinations for new replicas
- **CANCELED**: The rebalance has been canceled
- **TIMEOUT**: The normal execution slot was released after the timeout, but the task remains non-final. The coordinator retries the current migration phase idempotently, with a growing backoff, until the task reaches `COMPLETED` or `FAILED`. Only a bounded number of timed-out tasks is tracked at the same time, so a rebalance stops admitting new bucket migrations while too many tasks are still being reconciled

When a bucket migration changes both its replicas and its leader, completion requires the planned leader to acknowledge the final state. This also applies after coordinator recovery. If the planned leader is temporarily offline or has not caught up, the migration waits for it and remains subject to the timeout and recovery limits below.

#### Timeout and Recovery Settings

Configure the following coordinator options in `server.yaml` to match your cluster's recovery objectives and resource capacity. The values below are the defaults. Restart the coordinator servers after changing these settings.

```yaml
coordinator.rebalance.target-unavailable-timeout: 30 min
coordinator.rebalance.no-progress-timeout: 24 h
coordinator.rebalance.max-tracked-timed-out-tasks: 8
```

- `target-unavailable-timeout`: A timed-out bucket migration is marked `FAILED` after its target tablet servers remain unavailable without observed bucket-state progress for this duration. Progress or all target servers becoming live resets the timer.
- `no-progress-timeout`: A timed-out bucket migration is marked `FAILED` after this duration without observed bucket-state progress, even when its target servers are live. Progress resets the timer, so this is not a limit on the total migration duration. Either timeout can cause a migration to fail.
- `max-tracked-timed-out-tasks`: New bucket migrations stop being admitted when this many timed-out migrations remain non-final. Admission resumes when a tracked migration reaches a final status. A higher limit allows more migrations to remain active and increases coordinator and ZooKeeper work.

Only target-relevant assignment, leader, and ISR changes count as observed progress. Changes involving only replicas that are being removed do not reset either progress timer.

Both durations must be at least `1 ms` and fit in a signed 64-bit millisecond value; the task limit must be at least `1`. Invalid values prevent coordinator initialization. Timeouts are evaluated during periodic reconciliation, so the transition to `FAILED` can occur after the configured duration has elapsed.

New rebalance plans are stored in remote storage. During a rolling upgrade from a version that does not support this format, the deployment platform must block new rebalance requests until **all** Coordinators, including standbys, have been upgraded. Existing inline tasks remain in ZooKeeper and can still be recovered, canceled, or completed in their original format.

A remote plan is written once; canceling or completing the rebalance only updates its ZooKeeper state. Do not roll back a Coordinator to a version that cannot read the remote format while ZooKeeper still references a remote plan, even for a completed task.

The Coordinator loads the saved plan synchronously during startup or leader takeover. If the load fails, rebalance requests stay blocked to protect the existing task. Restore access to the plan and restart the Coordinator or trigger a failover to retry.

The remote task's optional `canceled_bucket_bitmap` preserves the inline format's per-bucket `canceled: true` flags without rewriting the plan. Its bits correspond to plan buckets sorted by table ID, partition ID (no partition sorts first), then bucket ID. Each set bit marks an explicitly canceled bucket. The bitmap uses Base64-encoded Java `BitSet` bytes; an absent field means no buckets were explicitly canceled.

### 4. Control Rebalance Speed

The coordinator controls rebalance parallelism with `coordinator.rebalance.max-inflight-tasks`, which limits how many bucket-level rebalance tasks can run at the same time. The default value is `4`.

Increase the value to speed up rebalance when the cluster has enough network, disk, and TabletServer capacity. Decrease the value to reduce the number of simultaneous bucket movements. The value must be at least `1`. A new value is used the next time the coordinator admits pending work; lowering it does not cancel tasks that are already running.

This option can be updated dynamically through cluster configuration updates. See [Updating Cluster Configs](updating-configs.md#updating-cluster-configs) for the Java and Flink SQL APIs.

### 5. Cancel Rebalance (If Needed)

Cancel an ongoing rebalance operation if necessary:

```java
// Cancel a specific rebalance
admin.cancelRebalance(rebalanceId).get();

// Cancel the most recent rebalance
admin.cancelRebalance(null).get();
```

**Important Notes:**
- Only rebalance operations in `NOT_STARTED` or `REBALANCING` status can be canceled
- Already completed bucket migrations will not be rolled back
- Bucket migrations that have not changed anything yet are canceled right away, migrations that are already under way are drained first so that no bucket is left half-migrated
- After cancellation, the rebalance status will change to `CANCELED`

### 6. Remove Server Tags (After Completion)

After rebalance completes and maintenance is done, remove server tags to restore normal operation:

```java
// Remove tags from servers that are back online
admin.removeServerTag(Arrays.asList(1, 2), ServerTag.TEMPORARY_OFFLINE).get();
```

## Using Java Client

Here is a complete example demonstrating the rebalance workflow using the Java Client:

```java
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.cluster.rebalance.GoalType;
import org.apache.fluss.cluster.rebalance.RebalanceProgress;
import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.cluster.rebalance.ServerTag;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

public class RebalanceExample {
    public static void main(String[] args) throws Exception {
        Admin admin = // ... create admin client
        
        try {
            // Step 1: Tag servers for decommissioning
            System.out.println("Tagging server 0 for permanent offline...");
            admin.addServerTag(Collections.singletonList(0), ServerTag.PERMANENT_OFFLINE).get();
            
            // Step 2: Trigger rebalance
            System.out.println("Triggering rebalance...");
            List<GoalType> goals = Arrays.asList(
                GoalType.RACK_AWARE,
                GoalType.TABLE_REPLICA_DISTRIBUTION,
                GoalType.REPLICA_DISTRIBUTION,
                GoalType.TABLE_LEADER_DISTRIBUTION,
                GoalType.LEADER_DISTRIBUTION
            );
            String rebalanceId = admin.rebalance(goals).get();
            System.out.println("Rebalance started with ID: " + rebalanceId);
            
            // Step 3: Monitor progress
            boolean isComplete = false;
            while (!isComplete) {
                Thread.sleep(5000); // Poll every 5 seconds
                
                Optional<RebalanceProgress> progress = admin.listRebalanceProgress(rebalanceId).get();
                if (progress.isPresent()) {
                    RebalanceProgress p = progress.get();
                    System.out.printf("Status: %s, Progress: %.2f%%\n", 
                        p.status(), p.progress() * 100);
                    
                    if (RebalanceStatus.FINAL_STATUSES.contains(p.status())) {
                        isComplete = true;
                        System.out.println("Rebalance finished with status: " + p.status());
                    }
                }
            }
            
            // Step 4: Verify completion
            Optional<RebalanceProgress> finalProgress = admin.listRebalanceProgress(rebalanceId).get();
            if (finalProgress.isPresent() && 
                finalProgress.get().status() == RebalanceStatus.COMPLETED) {
                System.out.println("Rebalance completed successfully!");
            }
            
        } catch (Exception e) {
            System.err.println("Rebalance failed: " + e.getMessage());
            // Optionally cancel the rebalance on error
            // admin.cancelRebalance(rebalanceId).get();
        } finally {
            admin.close();
        }
    }
}
```

## Using Flink Stored Procedures

For rebalancing operations, Fluss provides convenient Flink stored procedures that can be called directly from Flink SQL. See [Rebalance Procedures](/docs/engine-flink/procedures.md#rebalance-procedures) for detailed documentation on using the following procedures:

- **add_server_tag**: Tag servers before rebalancing
- **remove_server_tag**: Remove tags after rebalancing
- **rebalance**: Trigger rebalance operation
- **list_rebalance**: Monitor rebalance progress
- **cancel_rebalance**: Cancel ongoing rebalance

Example using Flink SQL:

```sql
-- Tag a server for permanent offline
CALL sys.add_server_tag('0', 'PERMANENT_OFFLINE');

-- Trigger rebalance with rack-aware goal (recommended)
CALL sys.rebalance('RACK_AWARE,TABLE_REPLICA_DISTRIBUTION,REPLICA_DISTRIBUTION,TABLE_LEADER_DISTRIBUTION,LEADER_DISTRIBUTION');

-- Monitor progress
CALL sys.list_rebalance();

-- Cancel if needed
CALL sys.cancel_rebalance();
```

## Best Practices

### Goal Ordering for Rack Awareness

When your cluster is deployed across multiple racks for high availability, always place `RACK_AWARE` as the **first** goal in your rebalance request. This ensures that:

1. The rebalance algorithm first satisfies rack distribution constraints
2. Subsequent goals (like `TABLE_REPLICA_DISTRIBUTION`, `REPLICA_DISTRIBUTION`, `TABLE_LEADER_DISTRIBUTION` and `LEADER_DISTRIBUTION`) only consider movements that maintain rack awareness
3. You won't end up with multiple replicas of the same bucket on the same rack

**Recommended goal order for multi-rack deployments:**
```java
List<GoalType> goals = Arrays.asList(
    GoalType.RACK_AWARE,                 // First: ensure rack distribution
    GoalType.TABLE_REPLICA_DISTRIBUTION, // Second: balance replica count of each table
    GoalType.REPLICA_DISTRIBUTION,       // Third: balance replica count of the cluster
    GoalType.TABLE_LEADER_DISTRIBUTION,  // Fourth: balance leader count of each table
    GoalType.LEADER_DISTRIBUTION         // Fifth: balance leader count of the cluster
);
```

**Example using Flink SQL:**
```sql
-- Correct: RACK_AWARE first ensures rack-balanced assignments
CALL sys.rebalance('RACK_AWARE,TABLE_REPLICA_DISTRIBUTION,REPLICA_DISTRIBUTION,TABLE_LEADER_DISTRIBUTION,LEADER_DISTRIBUTION');

-- Incorrect: May produce non-rack-balanced assignments
-- CALL sys.rebalance('REPLICA_DISTRIBUTION,RACK_AWARE');  -- Don't do this!
```

:::warning
If `RACK_AWARE` is not placed first, replica movements generated by earlier goals may violate rack awareness constraints. The `RACK_AWARE` goal only validates and constrains movements; it does not undo movements made by prior goals.
:::

### General Best Practices

1. **Plan Ahead**: Tag servers appropriately before triggering rebalance to guide the algorithm
2. **Monitor Progress**: Regularly check rebalance status to ensure smooth operation
3. **Off-Peak Hours**: Schedule rebalance operations during off-peak hours to minimize impact
4. **Single Rebalance**: Fluss supports only one active rebalance operation at a time in the cluster
5. **Rebalance Parallelism**: Tune `coordinator.rebalance.max-inflight-tasks` based on cluster capacity.
6. **Backup First**: For production environments, ensure data is backed up before major topology changes
7. **Goal Priority**: Order rebalance goals by priority - the system attempts to achieve them in order
8. **Server Tags**: Use `TEMPORARY_OFFLINE` for maintenance scenarios to allow buckets to return after maintenance
9. **Rack Awareness First**: In multi-rack deployments, always place `RACK_AWARE` as the first goal

## Troubleshooting

### Rebalance Fails to Start

If rebalance fails to start:
- Check if another rebalance is already in progress
- Verify that all TabletServers are healthy and reachable
- Ensure the specified server IDs exist in the cluster

### Rebalance Takes Too Long

If rebalance is taking longer than expected:
- Check network bandwidth between TabletServers
- Verify disk I/O performance on TabletServers
- Monitor cluster load and resource utilization
- Consider increasing `coordinator.rebalance.max-inflight-tasks` if the cluster has enough capacity
- Consider canceling and retrying with fewer goals

### Rebalance Stuck in REBALANCING Status

If rebalance appears stuck:
- Check TabletServer logs for errors
- Verify network connectivity between servers
- Use `list_rebalance` to check detailed bucket progress
- If necessary, cancel and restart the rebalance operation
