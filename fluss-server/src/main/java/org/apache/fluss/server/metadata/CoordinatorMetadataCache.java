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

package org.apache.fluss.server.metadata;

import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.TabletServerInfo;
import org.apache.fluss.cluster.rebalance.ServerTag;
import org.apache.fluss.server.coordinator.CoordinatorServer;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

import static org.apache.fluss.utils.concurrent.LockUtils.inLock;

/** The implement of {@link ServerMetadataCache} for {@link CoordinatorServer}. */
public class CoordinatorMetadataCache implements ServerMetadataCache {

    private final Lock metadataLock = new ReentrantLock();

    @GuardedBy("metadataLock")
    private volatile NodeMetadataSnapshot metadataSnapshot =
            new NodeMetadataSnapshot(null, Collections.emptyMap(), Collections.emptyMap());

    public CoordinatorMetadataCache() {}

    @Override
    public boolean isAliveTabletServer(int serverId) {
        return metadataSnapshot.aliveTabletServers.containsKey(serverId);
    }

    @Override
    public Optional<PartitionTombstone> getPartitionTombstone(long tableId) {
        return Optional.empty();
    }

    @Override
    public Optional<ServerNode> getTabletServer(int serverId, String listenerName) {
        Map<Integer, ServerInfo> aliveTabletServers = metadataSnapshot.aliveTabletServers;
        return aliveTabletServers.containsKey(serverId)
                ? Optional.ofNullable(aliveTabletServers.get(serverId).node(listenerName))
                : Optional.empty();
    }

    @Override
    public Map<Integer, ServerNode> getAllAliveTabletServers(String listenerName) {
        Map<Integer, ServerInfo> aliveTabletServers = metadataSnapshot.aliveTabletServers;
        Map<Integer, ServerNode> serverNodes = new HashMap<>();
        for (Map.Entry<Integer, ServerInfo> entry : aliveTabletServers.entrySet()) {
            ServerNode serverNode = entry.getValue().node(listenerName);
            if (serverNode != null) {
                serverNodes.put(entry.getKey(), serverNode);
            }
        }
        return serverNodes;
    }

    /**
     * Returns the alive tablet servers on the given listener by server id, each carrying its {@link
     * ServerTag} and reported software version when available, from the same metadata snapshot.
     */
    public Map<Integer, ServerNode> getAllAliveTabletServersWithTags(String listenerName) {
        NodeMetadataSnapshot snapshot = metadataSnapshot;
        Map<Integer, ServerNode> serverNodes = new HashMap<>();
        for (Map.Entry<Integer, ServerInfo> entry : snapshot.aliveTabletServers.entrySet()) {
            ServerNode node = entry.getValue().node(listenerName);
            if (node != null) {
                serverNodes.put(
                        entry.getKey(),
                        new ServerNode(
                                node.id(),
                                node.host(),
                                node.port(),
                                node.serverType(),
                                node.rack(),
                                snapshot.serverTags.get(entry.getKey()),
                                node.softwareVersion()));
            }
        }
        return serverNodes;
    }

    @Override
    public @Nullable ServerNode getCoordinatorServer(String listenerName) {
        ServerInfo coordinatorServer = metadataSnapshot.coordinatorServer;
        return coordinatorServer != null ? coordinatorServer.node(listenerName) : null;
    }

    @Override
    public Set<TabletServerInfo> getAliveTabletServerInfos() {
        Map<Integer, ServerInfo> aliveTabletServers = metadataSnapshot.aliveTabletServers;
        Set<TabletServerInfo> tabletServerInfos = new HashSet<>();
        aliveTabletServers
                .values()
                .forEach(
                        serverInfo ->
                                tabletServerInfos.add(
                                        new TabletServerInfo(serverInfo.id(), serverInfo.rack())));
        return Collections.unmodifiableSet(tabletServerInfos);
    }

    public Set<ServerInfo> getLiveTabletServerInfos() {
        NodeMetadataSnapshot snapshot = metadataSnapshot;
        Map<Integer, ServerInfo> aliveTabletServers = snapshot.aliveTabletServers;
        Set<ServerInfo> serverInfos = new HashSet<>();
        aliveTabletServers.forEach(
                (serverId, serverInfo) -> {
                    ServerTag tag = snapshot.serverTags.get(serverId);
                    if (tag != ServerTag.PERMANENT_OFFLINE) {
                        serverInfos.add(serverInfo);
                    }
                });
        return Collections.unmodifiableSet(serverInfos);
    }

    /**
     * Servers with {@code PERMANENT_OFFLINE} tags are no longer returned here. So that no new
     * replicas will be assigned to these servers.
     */
    @Override
    public TabletServerInfo[] getLiveServers() {
        Set<TabletServerInfo> aliveTabletServerInfosWithoutOfflineServerTag =
                getAliveTabletServerInfos().stream()
                        .filter(
                                info -> {
                                    ServerTag tag = metadataSnapshot.serverTags.get(info.getId());
                                    return tag != ServerTag.PERMANENT_OFFLINE;
                                })
                        .collect(Collectors.toSet());
        TabletServerInfo[] server =
                new TabletServerInfo[aliveTabletServerInfosWithoutOfflineServerTag.size()];
        Iterator<TabletServerInfo> iterator =
                aliveTabletServerInfosWithoutOfflineServerTag.iterator();
        for (int i = 0; i < aliveTabletServerInfosWithoutOfflineServerTag.size(); i++) {
            server[i] = iterator.next();
        }
        return server;
    }

    public void updateMetadata(
            ServerInfo coordinatorServer,
            Set<ServerInfo> serverInfoSet,
            Map<Integer, ServerTag> serverTagMap) {
        inLock(
                metadataLock,
                () -> {
                    Map<Integer, ServerInfo> newAliveTableServers = new HashMap<>();
                    for (ServerInfo tabletServer : serverInfoSet) {
                        newAliveTableServers.put(tabletServer.id(), tabletServer);
                    }

                    this.metadataSnapshot =
                            new NodeMetadataSnapshot(
                                    coordinatorServer, newAliveTableServers, serverTagMap);
                });
    }

    private static class NodeMetadataSnapshot {
        final @Nullable ServerInfo coordinatorServer;
        final Map<Integer, ServerInfo> aliveTabletServers;
        final Map<Integer, ServerTag> serverTags;

        private NodeMetadataSnapshot(
                @Nullable ServerInfo coordinatorServer,
                Map<Integer, ServerInfo> aliveTabletServers,
                Map<Integer, ServerTag> serverTags) {
            this.coordinatorServer = coordinatorServer;
            this.aliveTabletServers = aliveTabletServers;
            this.serverTags = serverTags;
        }
    }
}
