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
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.fluss.client.utils.MetadataUtils.getOneAvailableTabletServerNode;
import static org.apache.fluss.client.utils.MetadataUtils.sendMetadataRequestAndRebuildCluster;
import static org.apache.fluss.client.utils.MetadataUtils.sendTableMetadataRequestAndRebuildCluster;
import static org.apache.fluss.utils.ExceptionUtils.stripExecutionException;
import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** The updater to initialize and update client metadata. */
public class MetadataUpdater {
    private static final Logger LOG = LoggerFactory.getLogger(MetadataUpdater.class);

    private static final int MAX_RETRY_TIMES = 3;
    private static final int RETRY_INTERVAL_MS = 100;

    private final Configuration conf;
    private final RpcClient rpcClient;
    private final Set<Integer> unavailableTabletServerIds = new CopyOnWriteArraySet<>();
    private final AtomicReference<Cluster> cluster;

    public MetadataUpdater(Configuration conf, RpcClient rpcClient) {
        this(rpcClient, conf, initializeCluster(conf, rpcClient));
    }

    @VisibleForTesting
    public MetadataUpdater(RpcClient rpcClient, Configuration conf, Cluster cluster) {
        this.rpcClient = rpcClient;
        this.conf = conf;
        this.cluster = new AtomicReference<>(cluster);
    }

    public Cluster getCluster() {
        return cluster.get();
    }

    @VisibleForTesting
    void setCluster(Cluster snapshot) {
        cluster.set(snapshot);
    }

    public @Nullable ServerNode getCoordinatorServer() {
        return cluster.get().getCoordinatorServer();
    }

    public Optional<Long> getPartitionId(PhysicalTablePath physicalTablePath) {
        return cluster.get().getPartitionId(physicalTablePath);
    }

    public long getPartitionIdOrElseThrow(PhysicalTablePath physicalTablePath) {
        return cluster.get().getPartitionIdOrElseThrow(physicalTablePath);
    }

    public Optional<BucketLocation> getBucketLocation(TableBucket tableBucket) {
        return cluster.get().getBucketLocation(tableBucket);
    }

    public int leaderFor(TablePath tablePath, TableBucket tableBucket) {
        Integer serverNode = cluster.get().leaderFor(tableBucket);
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
                serverNode = cluster.get().leaderFor(tableBucket);
                if (serverNode != null) {
                    break;
                }
            }

            if (serverNode == null) {
                throw new FlussRuntimeException(
                        "Leader not found after retry  "
                                + MAX_RETRY_TIMES
                                + " times for table bucket: "
                                + tableBucket);
            }
        }

        return serverNode;
    }

    private @Nullable ServerNode getTabletServer(int id) {
        return cluster.get().getTabletServer(id);
    }

    public @Nullable ServerNode getRandomTabletServer() {
        return cluster.get().getRandomTabletServer();
    }

    public CoordinatorGateway newCoordinatorServerClient() {
        return GatewayClientProxy.createGatewayProxy(
                this::getCoordinatorServer, rpcClient, CoordinatorGateway.class);
    }

    public TabletServerGateway newRandomTabletServerClient() {
        return GatewayClientProxy.createGatewayProxy(
                this::getRandomTabletServer, rpcClient, TabletServerGateway.class);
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
                        .filter(tablePath -> !cluster.get().getTableId(tablePath).isPresent())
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
        if (!cluster.get().getPartitionId(physicalTablePath).isPresent()) {
            updateMetadata(null, Collections.singleton(physicalTablePath), null);
        }
        return cluster.get().getPartitionId(physicalTablePath).isPresent();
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
            if (!cluster.get().getPartitionName(partitionId).isPresent()) {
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

    /**
     * Resolves a named index, refreshing the main table metadata on a cache miss.
     *
     * @param mainTablePath path of the main table
     * @param mainTableId expected ID of the main table
     * @param indexName name of the index declared on the main table
     * @return the physical index identity and bucket count
     * @throws NullPointerException if the path or name is null
     * @throws IllegalArgumentException if the name is empty
     * @throws TableNotExistException if the main table was dropped or replaced, or the index is
     *     absent
     * @throws RetriableException if metadata is temporarily unavailable
     * @throws FlussRuntimeException if the refresh is interrupted or otherwise fails
     */
    public IndexMetadata resolveIndexMetadata(
            TablePath mainTablePath, long mainTableId, String indexName) {
        checkNotNull(mainTablePath, "mainTablePath must not be null");
        checkNotNull(indexName, "indexName must not be null");
        checkArgument(!indexName.isEmpty(), "indexName must not be empty");
        Cluster snapshot = cluster.get();
        Optional<IndexMetadata> cached = findIndex(snapshot, mainTablePath, mainTableId, indexName);
        if (cached.isPresent()) {
            return cached.get();
        }
        Cluster updated = refreshIndexMetadata(mainTablePath);
        return requireIndex(updated, mainTablePath, mainTableId, indexName);
    }

    /**
     * Looks up an index bucket leader without requesting metadata from the server.
     *
     * @param index physical index metadata
     * @param bucketId zero-based bucket ID within the index
     * @return the leader's server ID, or null if the index or leader is not cached
     * @throws NullPointerException if {@code index} is null
     * @throws IllegalArgumentException if the bucket ID is outside the index
     * @throws TableNotExistException if the cached metadata shows the main table or index was
     *     replaced
     */
    @Nullable
    public Integer getCachedIndexLeader(IndexMetadata index, int bucketId) {
        return getCachedIndexLeader(cluster.get(), index, bucketId);
    }

    @Nullable
    private static Integer getCachedIndexLeader(
            Cluster snapshot, IndexMetadata index, int bucketId) {
        checkNotNull(index, "index must not be null");
        checkArgument(
                bucketId >= 0 && bucketId < index.getBucketCount(),
                "bucketId %s out of range [0, %s)",
                bucketId,
                index.getBucketCount());
        IndexMetadata cached = snapshot.getIndexMetadata(index.getIndexTableId()).orElse(null);
        if (cached == null) {
            Optional<Long> cachedTableId = snapshot.getTableId(index.getMainTablePath());
            if (cachedTableId.isPresent() && cachedTableId.get() > index.getMainTableId()) {
                throw new TableNotExistException(
                        "Main table "
                                + index.getMainTablePath()
                                + " no longer has ID "
                                + index.getMainTableId());
            }
            Optional<IndexMetadata> replacement =
                    snapshot.getIndexMetadata(index.getMainTableId(), index.getIndexName());
            if (replacement.isPresent()
                    && replacement.get().getIndexTableId() > index.getIndexTableId()) {
                throw new TableNotExistException(
                        "Index "
                                + index.getIndexName()
                                + " on "
                                + index.getMainTablePath()
                                + " no longer has ID "
                                + index.getIndexTableId());
            }
            return null;
        }
        if (!cached.equals(index)) {
            throw new TableNotExistException(
                    "Cached index "
                            + index.getIndexTableId()
                            + " does not match "
                            + index.getIndexName()
                            + " on "
                            + index.getMainTablePath());
        }
        return snapshot.leaderFor(new TableBucket(index.getIndexTableId(), bucketId));
    }

    /**
     * Returns the index bucket leader, refreshing metadata on a cache miss.
     *
     * @param index physical index metadata
     * @param bucketId zero-based bucket ID within the index
     * @return the leader's server ID
     * @throws NullPointerException if {@code index} is null
     * @throws IllegalArgumentException if the bucket ID is outside the index
     * @throws LeaderNotAvailableException if the bucket still has no leader after refresh
     * @throws TableNotExistException if either the main table or index was dropped or replaced
     * @throws RetriableException if metadata is temporarily unavailable
     * @throws FlussRuntimeException if the refresh is interrupted or otherwise fails
     */
    public int leaderForIndex(IndexMetadata index, int bucketId) {
        Integer cached = getCachedIndexLeader(cluster.get(), index, bucketId);
        if (cached != null) {
            return cached;
        }
        Cluster updated = refreshIndexMetadata(index.getMainTablePath());
        IndexMetadata refreshed =
                requireIndex(
                        updated,
                        index.getMainTablePath(),
                        index.getMainTableId(),
                        index.getIndexName());
        if (refreshed.getIndexTableId() < index.getIndexTableId()) {
            throw new StaleMetadataException("Received older index metadata for " + index);
        }
        if (!refreshed.equals(index)) {
            throw new TableNotExistException(
                    "Index "
                            + index.getIndexName()
                            + " on "
                            + index.getMainTablePath()
                            + " no longer has ID "
                            + index.getIndexTableId());
        }
        Integer leader = updated.leaderFor(new TableBucket(index.getIndexTableId(), bucketId));
        if (leader == null) {
            throw new LeaderNotAvailableException(
                    "Leader not available for index "
                            + index.getIndexName()
                            + " (tableId="
                            + index.getIndexTableId()
                            + ") bucket "
                            + bucketId);
        }
        return leader;
    }

    private static Optional<IndexMetadata> findIndex(
            Cluster snapshot, TablePath mainTablePath, long mainTableId, String indexName) {
        return snapshot.getTableId(mainTablePath)
                .filter(id -> id == mainTableId)
                .flatMap(id -> snapshot.getIndexMetadata(id, indexName));
    }

    private static IndexMetadata requireIndex(
            Cluster snapshot, TablePath mainTablePath, long mainTableId, String indexName) {
        if (snapshot.getTableId(mainTablePath).filter(id -> id < mainTableId).isPresent()) {
            throw new StaleMetadataException("Received older table metadata for " + mainTablePath);
        }
        return findIndex(snapshot, mainTablePath, mainTableId, indexName)
                .orElseThrow(
                        () ->
                                new TableNotExistException(
                                        "Index "
                                                + indexName
                                                + " not found on "
                                                + mainTablePath
                                                + " ("
                                                + mainTableId
                                                + ")"));
    }

    /**
     * Discards cached leaders while retaining the index identity and bucket count.
     *
     * @param indexTableId physical index table ID whose routes should be discarded
     */
    public void invalidateIndexRoutes(long indexTableId) {
        cluster.updateAndGet(current -> current.invalidateIndexRoutes(indexTableId));
    }

    /** Discards the cached identity and routes of a dropped index. */
    public void evictIndexMetadata(long indexTableId) {
        cluster.updateAndGet(current -> current.removeIndexMetadata(indexTableId));
    }

    private Cluster refreshIndexMetadata(TablePath mainTablePath) {
        ServerNode serverNode = null;
        try {
            Cluster updated;
            synchronized (this) {
                serverNode =
                        getOneAvailableTabletServerNode(cluster.get(), unavailableTabletServerIds);
                if (serverNode == null) {
                    Cluster bootstrap;
                    try {
                        bootstrap = initializeCluster(conf, rpcClient);
                    } catch (IllegalStateException failure) {
                        if (Thread.currentThread().isInterrupted()) {
                            throw new FlussRuntimeException("Failed to update metadata", failure);
                        }
                        throw new StaleMetadataException(failure.getMessage());
                    }
                    cluster.set(bootstrap);
                    unavailableTabletServerIds.removeIf(
                            bootstrap.getAliveTabletServers()::containsKey);
                    serverNode = bootstrap.getRandomTabletServer();
                    if (serverNode == null) {
                        throw new StaleMetadataException(
                                "No available tablet server to update metadata.");
                    }
                }
                Optional<Long> tableIdBefore = cluster.get().getTableId(mainTablePath);
                try {
                    updated =
                            sendTableMetadataRequestAndRebuildCluster(
                                    cluster, rpcClient, mainTablePath, serverNode);
                } catch (Exception failure) {
                    if (stripExecutionException(failure) instanceof TableNotExistException) {
                        cluster.updateAndGet(
                                current -> {
                                    Optional<Long> id = current.getTableId(mainTablePath);
                                    if (id.isPresent()
                                            && (!tableIdBefore.isPresent()
                                                    || id.get() > tableIdBefore.get())) {
                                        return current;
                                    }
                                    return current.removeIndexMetadata(mainTablePath);
                                });
                    }
                    throw failure;
                }
            }
            unavailableTabletServerIds.removeIf(updated.getAliveTabletServers()::containsKey);
            return updated;
        } catch (Exception e) {
            Throwable t = stripExecutionException(e);
            if (t instanceof TableNotExistException) {
                throw (TableNotExistException) t;
            }
            if (t instanceof LeaderNotAvailableException || t instanceof StaleMetadataException) {
                LOG.warn("Index metadata for {} is not ready.", mainTablePath, t);
                throw (RetriableException) t;
            }
            if (t instanceof RetriableException || t instanceof TimeoutException) {
                if (serverNode != null) {
                    unavailableTabletServerIds.add(serverNode.id());
                }
                LOG.warn(
                        "Failed to refresh index metadata for {} from {}.",
                        mainTablePath,
                        serverNode,
                        t);
                throw t instanceof RetriableException
                        ? (RetriableException) t
                        : new NetworkException(t);
            }
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new FlussRuntimeException("Failed to update metadata", t);
        }
    }

    @VisibleForTesting
    public void updateMetadata(
            @Nullable Set<TablePath> tablePaths,
            @Nullable Collection<PhysicalTablePath> tablePartitionNames,
            @Nullable Collection<Long> tablePartitionIds)
            throws PartitionNotExistException {
        ServerNode serverNode =
                getOneAvailableTabletServerNode(cluster.get(), unavailableTabletServerIds);
        try {
            synchronized (this) {
                if (serverNode == null) {
                    LOG.info(
                            "No available tablet server to update metadata, try to re-initialize cluster using bootstrap server.");
                    cluster.set(initializeCluster(conf, rpcClient));
                } else {
                    sendMetadataRequestAndRebuildCluster(
                            cluster,
                            rpcClient,
                            tablePaths,
                            tablePartitionNames,
                            tablePartitionIds,
                            serverNode);
                }
            }

            Map<Integer, ServerNode> aliveTabletServers = cluster.get().getAliveTabletServers();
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
            } else if (t instanceof PartitionNotExistException) {
                LOG.debug("Failed to update metadata because the partition does not exist", t);
                throw (PartitionNotExistException) t;
            } else {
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
                    getOneAvailableTabletServerNode(cluster.get(), unavailableTabletServerIds);
            if (serverNode == null) {
                // All known tablet servers are unavailable, re-initialize the cluster from the
                // bootstrap servers as the terminal recovery step and stop.
                synchronized (this) {
                    LOG.info(
                            "No available tablet server to refresh metadata, re-initializing cluster using bootstrap server.");
                    cluster.set(initializeCluster(conf, rpcClient));
                }
                unavailableTabletServerIds.removeIf(
                        cluster.get().getAliveTabletServers()::containsKey);
                return;
            }

            try {
                synchronized (this) {
                    sendMetadataRequestAndRebuildCluster(
                            cluster, rpcClient, null, null, null, serverNode);
                }
                // Refresh succeeded against a live server, the cluster node list is now up to date.
                unavailableTabletServerIds.removeIf(
                        cluster.get().getAliveTabletServers()::containsKey);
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
            cluster.updateAndGet(
                    current -> current.invalidPhysicalTableBucketMeta(physicalTablesToInvalid));
        }
    }

    /** Invalid the bucket metadata and partition ID mappings for the given physical table paths. */
    public void invalidPhysicalTableBucketAndPartitionMeta(
            Set<PhysicalTablePath> physicalTablesToInvalid) {
        if (!physicalTablesToInvalid.isEmpty()) {
            cluster.updateAndGet(
                    current ->
                            current.invalidPhysicalTableBucketAndPartitionMeta(
                                    physicalTablesToInvalid));
        }
    }

    /** Get the table physical paths by table ids and partition ids. */
    public Set<PhysicalTablePath> getPhysicalTablePathByIds(
            @Nullable Collection<Long> tableId,
            @Nullable Collection<TablePartition> tablePartitions) {
        Set<PhysicalTablePath> physicalTablePaths = new HashSet<>();
        if (tableId != null) {
            tableId.forEach(
                    id ->
                            cluster.get()
                                    .getTablePath(id)
                                    .ifPresent(
                                            p -> physicalTablePaths.add(PhysicalTablePath.of(p))));
        }

        if (tablePartitions != null) {
            for (TablePartition tablePartition : tablePartitions) {
                cluster.get()
                        .getTablePath(tablePartition.getTableId())
                        .ifPresent(
                                path -> {
                                    Optional<String> optPartition =
                                            cluster.get()
                                                    .getPartitionName(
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
