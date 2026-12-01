// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::cluster::{ServerNode, ServerType};
use crate::metadata::ServerTag;
use crate::proto::{DescribeClusterResponse, PbServerNode};
use crate::rpc::from_pb_server_node;
use std::collections::BTreeMap;

/// Cluster nodes and per-tablet-server replica counts reported by the coordinator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterDescription {
    pub coordinator_server: Option<DescribedServer>,
    /// Live standbys, excluding the active coordinator.
    pub coordinator_standbys: Vec<DescribedServer>,
    /// Only live tablet servers, keyed by server ID.
    pub tablet_servers: BTreeMap<i32, DescribedServer>,
    /// Includes offline servers with assigned replicas. A missing entry means
    /// the load is unknown; a live server with no replicas has an explicit zero load.
    pub tablet_server_loads: BTreeMap<i32, TabletServerLoad>,
}

/// Node identity and the inspection attributes supplied by the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedServer {
    pub node: ServerNode,
    pub rack: Option<String>,
    /// Absent if not tagged or the server reports a tag unknown to this client.
    pub server_tag: Option<ServerTag>,
    pub software_version: Option<String>,
}

/// Replica and leader counts for one tablet server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TabletServerLoad {
    pub num_replicas: i32,
    pub in_sync_replicas: i32,
    pub num_leader_replicas: i32,
    pub active_leader_replicas: i32,
    /// Assigned replicas whose bucket has no elected leader.
    pub leaderless_replicas: i32,
}

impl DescribedServer {
    fn from_pb(mut pb: PbServerNode, server_type: ServerType) -> Self {
        Self {
            rack: pb.rack.take(),
            server_tag: pb.server_tag.and_then(|v| ServerTag::try_from_i32(v).ok()),
            software_version: pb.software_version.take(),
            node: from_pb_server_node(pb, server_type),
        }
    }
}

impl ClusterDescription {
    pub(crate) fn from_pb(pb: DescribeClusterResponse) -> Self {
        let coordinator = |node| DescribedServer::from_pb(node, ServerType::CoordinatorServer);
        Self {
            coordinator_server: pb.coordinator_server.map(coordinator),
            coordinator_standbys: pb
                .coordinator_standbys
                .into_iter()
                .map(coordinator)
                .collect(),
            tablet_servers: pb
                .tablet_servers
                .into_iter()
                .map(|node| {
                    (
                        node.node_id,
                        DescribedServer::from_pb(node, ServerType::TabletServer),
                    )
                })
                .collect(),
            tablet_server_loads: pb
                .tablet_server_loads
                .into_iter()
                .map(|load| {
                    (
                        load.server_id,
                        TabletServerLoad {
                            num_replicas: load.num_replicas,
                            in_sync_replicas: load.in_sync_replicas,
                            num_leader_replicas: load.num_leader_replicas,
                            active_leader_replicas: load.active_leader_replicas,
                            leaderless_replicas: load.leaderless_replicas,
                        },
                    )
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::PbTabletServerLoad;

    #[test]
    fn inspection_keeps_node_attributes_and_assignments_independent() {
        let tagged = PbServerNode {
            node_id: 2,
            rack: Some("az-b".into()),
            server_tag: Some(ServerTag::PermanentOffline.to_i32()),
            software_version: Some("1.1".into()),
            ..Default::default()
        };
        let unknown_tag = PbServerNode {
            node_id: 3,
            server_tag: Some(999),
            ..Default::default()
        };
        let result = ClusterDescription::from_pb(DescribeClusterResponse {
            coordinator_server: None,
            coordinator_standbys: vec![PbServerNode {
                host: "standby".into(),
                ..Default::default()
            }],
            tablet_servers: vec![tagged, unknown_tag],
            tablet_server_loads: vec![
                PbTabletServerLoad {
                    server_id: 2,
                    ..Default::default()
                },
                PbTabletServerLoad {
                    server_id: 4,
                    num_replicas: 9,
                    in_sync_replicas: 6,
                    num_leader_replicas: 4,
                    active_leader_replicas: 3,
                    leaderless_replicas: 1,
                },
            ],
        });

        assert!(result.coordinator_server.is_none());
        assert_eq!(result.coordinator_standbys[0].node.host(), "standby");
        let server = &result.tablet_servers[&2];
        assert_eq!(server.rack.as_deref(), Some("az-b"));
        assert_eq!(server.server_tag, Some(ServerTag::PermanentOffline));
        assert_eq!(server.software_version.as_deref(), Some("1.1"));
        assert_eq!(result.tablet_servers[&3].server_tag, None);
        assert_eq!(result.tablet_server_loads[&2].num_replicas, 0);
        assert!(!result.tablet_server_loads.contains_key(&3));
        assert!(!result.tablet_servers.contains_key(&4));
        assert_eq!(
            result.tablet_server_loads[&4],
            TabletServerLoad {
                num_replicas: 9,
                in_sync_replicas: 6,
                num_leader_replicas: 4,
                active_leader_replicas: 3,
                leaderless_replicas: 1,
            }
        );
    }
}
