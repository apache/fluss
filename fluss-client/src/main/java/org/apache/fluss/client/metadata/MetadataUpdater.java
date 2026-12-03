/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.client.metadata;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.client.utils.ClientUtils;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.StaleMetadataException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableOrPartition;
import org.apache.fluss.metadata.TablePartition;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.GatewayClientProxy;
import org.apache.fluss.rpc.RpcClient;
import org.apache.fluss.rpc.gateway.AdminReadOnlyGateway;
import org.apache.fluss.rpc.gateway.CoordinatorGateway;
import org.apache.fluss.rpc.gateway.TabletServerGateway;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.apache.fluss.client.utils.MetadataUtils.getOneAvailableTabletServerNode;
import static org.apache.fluss.client.utils.MetadataUtils.sendMetadataRequestAndRebuildCluster;
import static org.apache.fluss.client.utils.MetadataUtils.sendMetadataRequestAndRebuildClusterAsync;
import static org.apache.fluss.utils.ExceptionUtils.stripExecutionException;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** The updater to initialize and update client metadata. */
public class MetadataUpdater {
    private static final Logger LOG = LoggerFactory.getLogger(MetadataUpdater.class);

    private static final int MAX_RETRY_TIMES = 3;
    private static final int RETRY_INTERVAL_MS = 100;

    private final Configuration conf;
    private final RpcClient rpcClient;
    private final Set<Integer> unavailableTabletServerIds = new CopyOnWriteArraySet<>();
    protected volatile Cluster cluster;

    public MetadataUpdater(Configuration conf, RpcClient rpcClient) {
        this(rpcClient, conf, initializeCluster(conf, rpcClient));
    }

    @VisibleForTesting
    public MetadataUpdater(RpcClient rpcClient, Configuration conf, Cluster cluster) {
        this.rpcClient = rpcClient;
        this.conf = conf;
        this.cluster = cluster;
    }

    public Cluster getCluster() {
        return cluster;
    }

    /** Returns the configured timeout for synchronous metadata preparation. */
    public Duration getRequestTimeout() {
        return conf.get(ConfigOptions.CLIENT_REQUEST_TIMEOUT);
    }

    public @Nullable ServerNode getCoordinatorServer() {
        return cluster.getCoordinatorServer();
    }

    public Optional<Long> getPartitionId(PhysicalTablePath physicalTablePath) {
        return cluster.getPartitionId(physicalTablePath);
    }

    public long getPartitionIdOrElseThrow(PhysicalTablePath physicalTablePath) {
        return cluster.getPartitionIdOrElseThrow(physicalTablePath);
    }

    public Optional<BucketLocation> getBucketLocation(TableBucket tableBucket) {
        return cluster.getBucketLocation(tableBucket);
    }

    public int leaderFor(TablePath tablePath, TableBucket tableBucket) {
        Integer serverNode = cluster.leaderFor(tableBucket);
        if (serverNode == null) {
            for (int i = 0; i < MAX_RETRY_TIMES; i++) {
                // check if bucket is for a partition
                if (tableBucket.getPartitionId() != null) {
                    updateMetadata(
                            Collections.singleton(tablePath),
                            null,
                            Collections.singleton(tableBucket.getPartitionId()));
                } else {
                    updateMetadata(Collections.singleton(tablePath), null, null);
                }
                serverNode = cluster.leaderFor(tableBucket);
                if (serverNode != null) {
                    break;
                }
            }

            if (serverNode == null) {
                throw new LeaderNotAvailableException(
                        "Leader not found after retry  "
                                + MAX_RETRY_TIMES
                                + " times for table bucket: "
                                + tableBucket);
            }
        }

        return serverNode;
    }

    private @Nullable ServerNode getTabletServer(int id) {
        return cluster.getTabletServer(id);
    }

    public @Nullable ServerNode getRandomTabletServer() {
        return cluster.getRandomTabletServer();
    }

    public CoordinatorGateway newCoordinatorServerClient() {
        return GatewayClientProxy.createGatewayProxy(
                this::getCoordinatorServer, rpcClient, CoordinatorGateway.class);
    }

    public TabletServerGateway newRandomTabletServerClient() {
        return GatewayClientProxy.createGatewayProxy(
                this::getRandomTabletServer, rpcClient, TabletServerGateway.class);
    }

    /**
     * Returns a client for the leader of {@code tableBucket}, looking the leader up if it is not
     * cached.
     *
     * @throws LeaderNotAvailableException if the leader is unknown or not in the metadata
     */
    public TabletServerGateway newTabletServerClientForLeader(
            TablePath tablePath, TableBucket tableBucket) {
        int leader = leaderFor(tablePath, tableBucket);
        TabletServerGateway gateway = newTabletServerClientForNode(leader);
        if (gateway == null) {
            invalidBucketMeta(tablePath, tableBucket);
            throw new LeaderNotAvailableException(
                    "The leader of bucket " + tableBucket + " is not in the metadata.");
        }
        return gateway;
    }

    public @Nullable TabletServerGateway newTabletServerClientForNode(int serverId) {
        ServerNode serverNode = getTabletServer(serverId);
        return serverNode == null ? null : newTabletServerClientForNode(serverNode);
    }

    /**
     * Creates a tablet server gateway using the given node's endpoint without consulting cached
     * metadata.
     *
     * @param serverNode the tablet server node to connect to
     * @return a gateway for the supplied node
     */
    public TabletServerGateway newTabletServerClientForNode(ServerNode serverNode) {
        checkNotNull(serverNode, "serverNode must not be null");
        return GatewayClientProxy.createGatewayProxy(
                () -> serverNode, rpcClient, TabletServerGateway.class);
    }

    public void checkAndUpdateTableMetadata(Set<TablePath> tablePaths) {
        Set<TablePath> needUpdateTablePaths =
                tablePaths.stream()
                        .filter(tablePath -> !cluster.getTableId(tablePath).isPresent())
                        .collect(Collectors.toSet());
        if (!needUpdateTablePaths.isEmpty()) {
            updateMetadata(needUpdateTablePaths, null, null);
        }
    }

    /**
     * Check the partition exists in metadata cache, if not, try to update the metadata cache, if
     * not exist yet, throw exception.
     *
     * <p>and update partition metadata .
     */
    public boolean checkAndUpdatePartitionMetadata(PhysicalTablePath physicalTablePath)
            throws PartitionNotExistException {
        if (!cluster.getPartitionId(physicalTablePath).isPresent()) {
            updateMetadata(null, Collections.singleton(physicalTablePath), null);
        }
        return cluster.getPartitionId(physicalTablePath).isPresent();
    }

    /**
     * Check the table/partition bucket info for the given table bucket exist in metadata cache, if
     * not, try to update the metadata cache.
     */
    public void checkAndUpdateMetadata(TablePath tablePath, TableBucket tableBucket) {
        if (tableBucket.getPartitionId() == null) {
            checkAndUpdateTableMetadata(Collections.singleton(tablePath));
        } else {
            checkAndUpdatePartitionMetadata(
                    tablePath, Collections.singleton(tableBucket.getPartitionId()));
        }
    }

    /**
     * Check the partitions info for the given partition ids exist in metadata cache, if not, try to
     * update the metadata cache.
     *
     * <p>Note: it'll assume the partition ids belong to the given {@code tablePath}
     */
    public void checkAndUpdatePartitionMetadata(
            TablePath tablePath, Collection<Long> partitionIds) {
        Set<Long> needUpdatePartitionIds = new HashSet<>();
        for (Long partitionId : partitionIds) {
            if (!cluster.getPartitionName(partitionId).isPresent()) {
                needUpdatePartitionIds.add(partitionId);
            }
        }

        if (!needUpdatePartitionIds.isEmpty()) {
            updateMetadata(Collections.singleton(tablePath), null, needUpdatePartitionIds);
        }
    }

    public void updateTableOrPartitionMetadata(TablePath tablePath, @Nullable Long partitionId) {
        Collection<Long> partitionIds =
                partitionId == null ? null : Collections.singleton(partitionId);
        updateMetadata(Collections.singleton(tablePath), null, partitionIds);
    }

    /**
     * Returns the bucket count of the table or partition at {@code physicalTablePath} from the
     * coordinator, which reads it from ZooKeeper rather than from a tablet server's cache. Empty if
     * the path no longer resolves to {@code tableId} and {@code partitionId}, e.g. because it was
     * dropped and re-created. The cached cluster is not updated. The future may never complete, as
     * RpcClient has no request timeout.
     */
    public CompletableFuture<OptionalInt> getBucketCountFromCoordinator(
            PhysicalTablePath physicalTablePath, long tableId, @Nullable Long partitionId) {
        TablePath tablePath = physicalTablePath.getTablePath();
        boolean partitioned = physicalTablePath.getPartitionName() != null;
        return sendMetadataRequestAndRebuildClusterAsync(
                        newCoordinatorServerClient(),
                        true,
                        cluster,
                        Collections.singleton(tablePath),
                        partitioned ? Collections.singleton(physicalTablePath) : null,
                        null)
                .thenApply(
                        coordinatorCluster ->
                                bucketCount(
                                        coordinatorCluster,
                                        physicalTablePath,
                                        tableId,
                                        partitionId));
    }

    private static OptionalInt bucketCount(
            Cluster coordinatorCluster,
            PhysicalTablePath physicalTablePath,
            long tableId,
            @Nullable Long partitionId) {
        TablePath tablePath = physicalTablePath.getTablePath();
        boolean partitioned = physicalTablePath.getPartitionName() != null;
        Long currentPartitionId =
                partitioned
                        ? coordinatorCluster.getPartitionId(physicalTablePath).orElse(null)
                        : null;
        if (!coordinatorCluster.getTableId(tablePath).equals(Optional.of(tableId))
                || !Objects.equals(currentPartitionId, partitionId)) {
            return OptionalInt.empty();
        }
        return coordinatorCluster
                .getBucketCount(TableOrPartition.of(tableId, partitionId))
                .map(OptionalInt::of)
                .orElse(OptionalInt.empty());
    }

    /**
     * Refreshes a physical target, propagating failures instead of falling back to stale metadata.
     */
    public void refreshPhysicalTableMetadata(TablePath tablePath, @Nullable Long partitionId) {
        updateMetadata(
                Collections.singleton(tablePath),
                null,
                partitionId == null ? null : Collections.singleton(partitionId),
                true);
    }

    /** Update the table or partition metadata info. */
    public void updatePhysicalTableMetadata(Set<PhysicalTablePath> physicalTablePaths) {
        Set<TablePath> updateTablePaths = new HashSet<>();
        Set<PhysicalTablePath> updatePartitionPath = new HashSet<>();
        for (PhysicalTablePath physicalTablePath : physicalTablePaths) {
            if (physicalTablePath.getPartitionName() == null) {
                updateTablePaths.add(physicalTablePath.getTablePath());
            } else {
                updatePartitionPath.add(physicalTablePath);
            }
        }
        updateMetadata(updateTablePaths, updatePartitionPath, null);
    }

    /** Resolves an index by its owning table generation and name. */
    public IndexMetadata resolveIndexMetadata(
            TablePath mainTablePath, long mainTableId, String indexName) {
        Optional<IndexMetadata> cached = cluster.getIndexMetadata(mainTableId, indexName);
        if (cached.isPresent()) {
            return cached.get();
        }
        updateMetadata(Collections.singleton(mainTablePath), null, null);
        return cluster.getIndexMetadata(mainTableId, indexName)
                .orElseThrow(
                        () ->
                                new StaleMetadataException(
                                        "Index "
                                                + indexName
                                                + " is not registered on "
                                                + mainTablePath
                                                + " ("
                                                + mainTableId
                                                + ")"));
    }

    @VisibleForTesting
    public void updateMetadata(
            @Nullable Set<TablePath> tablePaths,
            @Nullable Collection<PhysicalTablePath> tablePartitionNames,
            @Nullable Collection<Long> tablePartitionIds)
            throws PartitionNotExistException, TableNotExistException {
        updateMetadata(tablePaths, tablePartitionNames, tablePartitionIds, false);
    }

    private void updateMetadata(
            @Nullable Set<TablePath> tablePaths,
            @Nullable Collection<PhysicalTablePath> tablePartitionNames,
            @Nullable Collection<Long> tablePartitionIds,
            boolean propagateRetriableErrors) {
        ServerNode serverNode =
                getOneAvailableTabletServerNode(cluster, unavailableTabletServerIds);
        try {
            synchronized (this) {
                if (serverNode == null) {
                    LOG.info(
                            "No available tablet server to update metadata, try to re-initialize cluster using bootstrap server.");
                    cluster = initializeCluster(conf, rpcClient);
                    if (propagateRetriableErrors) {
                        // Bootstrap discovers servers, not the requested physical target.
                        ServerNode discovered =
                                getOneAvailableTabletServerNode(cluster, Collections.emptySet());
                        if (discovered == null) {
                            throw new NetworkException(
                                    "No tablet server available after bootstrap.");
                        }
                        cluster =
                                sendMetadataRequestAndRebuildCluster(
                                        cluster,
                                        rpcClient,
                                        tablePaths,
                                        tablePartitionNames,
                                        tablePartitionIds,
                                        discovered);
                    }
                } else {
                    cluster =
                            sendMetadataRequestAndRebuildCluster(
                                    cluster,
                                    rpcClient,
                                    tablePaths,
                                    tablePartitionNames,
                                    tablePartitionIds,
                                    serverNode);
                }
            }

            Map<Integer, ServerNode> aliveTabletServers = cluster.getAliveTabletServers();
            unavailableTabletServerIds.removeIf(aliveTabletServers::containsKey);
            if (!unavailableTabletServerIds.isEmpty()) {
                LOG.info(
                        "After update metadata, unavailable tabletServer set: {}",
                        unavailableTabletServerIds);
            }
        } catch (Exception e) {
            Throwable t = stripExecutionException(e);
            if (t instanceof RetriableException || t instanceof TimeoutException) {
                if (serverNode != null) {
                    unavailableTabletServerIds.add(serverNode.id());
                    LOG.warn(
                            "tabletServer {} is unavailable for updating metadata for retriable exception. unavailable tabletServer set {}",
                            serverNode,
                            unavailableTabletServerIds);
                }
                LOG.warn("Failed to update metadata, but the exception is re-triable.", t);
                if (propagateRetriableErrors) {
                    if (t instanceof RuntimeException) {
                        throw (RuntimeException) t;
                    }
                    throw new FlussRuntimeException("Failed to update metadata", t);
                }
            } else if (t instanceof PartitionNotExistException) {
                LOG.debug("Failed to update metadata because the partition does not exist", t);
                throw (PartitionNotExistException) t;
            } else if (t instanceof TableNotExistException) {
                LOG.debug("Failed to update metadata because the table does not exist", t);
                throw (TableNotExistException) t;
            } else {
                if (t instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new FlussRuntimeException("Failed to update metadata", t);
            }
        }
    }

    /**
     * Refreshes the cluster node list until a live server is reached, falling back to a bootstrap
     * re-initialization when no tablet server is available.
     *
     * <p>This is the recovery entry point for stale server addresses (e.g., during rolling upgrades
     * where every tablet server IP changes). Unlike {@link #updateMetadata}, which only probes a
     * single server per call, this method loops: each failed server is marked unavailable so the
     * next iteration picks a different one, and once all known servers are exhausted it
     * re-initializes the cluster from the bootstrap servers. The loop is therefore bounded by the
     * number of known servers (at most N attempts + 1 bootstrap) and always converges.
     *
     * <p>No additional backoff is introduced here on purpose: each failed attempt already pays a
     * connection timeout, and the terminal bootstrap path ({@link
     * #tryToInitializeClusterWithRetries}) carries its own exponential backoff. Keeping this method
     * a plain "loop until available or bootstrap" avoids over-engineering and stacking redundant
     * throttling layers.
     */
    public void refreshClusterUntilAvailable() {
        while (true) {
            ServerNode serverNode =
                    getOneAvailableTabletServerNode(cluster, unavailableTabletServerIds);
            if (serverNode == null) {
                // All known tablet servers are unavailable, re-initialize the cluster from the
                // bootstrap servers as the terminal recovery step and stop.
                synchronized (this) {
                    LOG.info(
                            "No available tablet server to refresh metadata, re-initializing cluster using bootstrap server.");
                    cluster = initializeCluster(conf, rpcClient);
                }
                unavailableTabletServerIds.removeIf(cluster.getAliveTabletServers()::containsKey);
                return;
            }

            try {
                synchronized (this) {
                    cluster =
                            sendMetadataRequestAndRebuildCluster(
                                    cluster, rpcClient, null, null, null, serverNode);
                }
                // Refresh succeeded against a live server, the cluster node list is now up to date.
                unavailableTabletServerIds.removeIf(cluster.getAliveTabletServers()::containsKey);
                return;
            } catch (Exception e) {
                Throwable t = stripExecutionException(e);
                if (t instanceof RetriableException || t instanceof TimeoutException) {
                    unavailableTabletServerIds.add(serverNode.id());
                    LOG.warn(
                            "tabletServer {} is unavailable for refreshing metadata for retriable exception, trying the next server. unavailable tabletServer set {}",
                            serverNode,
                            unavailableTabletServerIds,
                            t);
                    // Continue the loop to try the next available server, or fall back to
                    // bootstrap when none remain.
                } else {
                    throw new FlussRuntimeException("Failed to refresh metadata", t);
                }
            }
        }
    }

    /**
     * Initialize Cluster. This step just to get the coordinator server address and alive tablet
     * servers according to the config {@link ConfigOptions#BOOTSTRAP_SERVERS}.
     */
    private static Cluster initializeCluster(Configuration conf, RpcClient rpcClient) {
        List<InetSocketAddress> inetSocketAddresses =
                ClientUtils.parseAndValidateAddresses(conf.get(ConfigOptions.BOOTSTRAP_SERVERS));
        Cluster cluster = null;
        Exception lastException = null;
        for (InetSocketAddress address : inetSocketAddresses) {
            ServerNode serverNode = null;
            try {
                serverNode =
                        new ServerNode(
                                -1, address.getHostString(), address.getPort(), ServerType.UNKNOWN);
                ServerNode finalServerNode = serverNode;
                AdminReadOnlyGateway adminReadOnlyGateway =
                        GatewayClientProxy.createGatewayProxy(
                                () -> finalServerNode, rpcClient, AdminReadOnlyGateway.class);
                if (inetSocketAddresses.size() == 1) {
                    // if there is only one bootstrap server, we can retry to connect to it.
                    cluster =
                            tryToInitializeClusterWithRetries(
                                    rpcClient, serverNode, adminReadOnlyGateway, MAX_RETRY_TIMES);
                } else {
                    cluster = tryToInitializeCluster(adminReadOnlyGateway);
                    break;
                }
            } catch (Exception e) {
                // Disconnect only the failed bootstrap endpoint so the next retry can
                // rebuild its connection without affecting other bootstrap endpoints.
                if (serverNode != null) {
                    rpcClient.disconnect(serverNode);
                }
                LOG.error(
                        "Failed to initialize fluss client connection to bootstrap server: {}",
                        address,
                        e);
                lastException = e;
            }
        }

        if (cluster == null && lastException != null) {
            String errorMsg =
                    "Failed to initialize fluss client connection to bootstrap servers: "
                            + inetSocketAddresses
                            + ". \nReason: "
                            + lastException.getMessage();
            LOG.error(errorMsg);
            throw new IllegalStateException(errorMsg, lastException);
        }

        return cluster;
    }

    @VisibleForTesting
    static @Nullable Cluster tryToInitializeClusterWithRetries(
            RpcClient rpcClient,
            ServerNode serverNode,
            AdminReadOnlyGateway gateway,
            int maxRetryTimes)
            throws Exception {
        int retryCount = 0;
        while (retryCount <= maxRetryTimes) {
            try {
                return tryToInitializeCluster(gateway);
            } catch (Exception e) {
                Throwable cause = stripExecutionException(e);
                // in case of bootstrap is recovering, we should retry to connect.
                if (!(cause instanceof StaleMetadataException
                                || cause instanceof NetworkException
                                || cause instanceof TimeoutException)
                        || retryCount >= maxRetryTimes) {
                    throw e;
                }

                // Disconnect only the failed bootstrap endpoint so the next retry can
                // rebuild its connection without affecting other bootstrap endpoints.
                rpcClient.disconnect(serverNode);

                long delayMs = (long) (RETRY_INTERVAL_MS * Math.pow(2, retryCount));
                LOG.warn(
                        "Failed to connect to bootstrap server: {} (retry {}/{}). Retrying in {} ms.",
                        serverNode,
                        retryCount + 1,
                        maxRetryTimes,
                        delayMs,
                        e);

                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted during retry sleep", ex);
                }
                retryCount++;
            }
        }

        return null;
    }

    private static Cluster tryToInitializeCluster(AdminReadOnlyGateway adminReadOnlyGateway)
            throws Exception {
        return sendMetadataRequestAndRebuildCluster(adminReadOnlyGateway, Collections.emptySet());
    }

    /** Invalid the bucket metadata for the given physical table paths. */
    public void invalidPhysicalTableBucketMeta(Set<PhysicalTablePath> physicalTablesToInvalid) {
        if (!physicalTablesToInvalid.isEmpty()) {
            cluster = cluster.invalidPhysicalTableBucketMeta(physicalTablesToInvalid);
        }
    }

    /**
     * Drops the cached bucket metadata of the table or partition of {@code tableBucket}, so the
     * next request looks its leaders up again.
     */
    public void invalidBucketMeta(TablePath tablePath, TableBucket tableBucket) {
        Long partitionId = tableBucket.getPartitionId();
        invalidPhysicalTableBucketMeta(
                partitionId == null
                        ? Collections.singleton(PhysicalTablePath.of(tablePath))
                        : getPhysicalTablePathByIds(
                                null,
                                Collections.singleton(
                                        new TablePartition(
                                                tableBucket.getTableId(), partitionId))));
    }

    /** Invalid the bucket metadata and partition ID mappings for the given physical table paths. */
    public void invalidPhysicalTableBucketAndPartitionMeta(
            Set<PhysicalTablePath> physicalTablesToInvalid) {
        if (!physicalTablesToInvalid.isEmpty()) {
            cluster = cluster.invalidPhysicalTableBucketAndPartitionMeta(physicalTablesToInvalid);
        }
    }

    /** Get the table physical paths by table ids and partition ids. */
    public Set<PhysicalTablePath> getPhysicalTablePathByIds(
            @Nullable Collection<Long> tableId,
            @Nullable Collection<TablePartition> tablePartitions) {
        Set<PhysicalTablePath> physicalTablePaths = new HashSet<>();
        if (tableId != null) {
            Cluster snapshot = cluster;
            for (long id : tableId) {
                snapshot.getTablePath(id)
                        .map(PhysicalTablePath::of)
                        .ifPresent(physicalTablePaths::add);
                snapshot.getIndexMetadata(id)
                        .map(index -> new PhysicalTablePath.IndexPath(index.getMainTablePath(), id))
                        .ifPresent(physicalTablePaths::add);
            }
        }

        if (tablePartitions != null) {
            for (TablePartition tablePartition : tablePartitions) {
                cluster.getTablePath(tablePartition.getTableId())
                        .ifPresent(
                                path -> {
                                    Optional<String> optPartition =
                                            cluster.getPartitionName(
                                                    tablePartition.getPartitionId());
                                    optPartition.ifPresent(
                                            p ->
                                                    physicalTablePaths.add(
                                                            PhysicalTablePath.of(path, p)));
                                });
            }
        }
        return physicalTablePaths;
    }
}
