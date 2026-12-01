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

use super::*;
use crate::client::FlussAdmin;
use crate::proto::{DatabaseExistsResponse, DropDatabaseResponse, ListPartitionInfosResponse};
use ApiKey::{DatabaseExists, DropDatabase, ListDatabases, ListPartitionInfos, MetaData};
use ServerType::{CoordinatorServer, TabletServer};

async fn listen() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn node(listener: &TcpListener) -> PbServerNode {
    let addr = listener.local_addr().unwrap();
    PbServerNode {
        host: addr.ip().to_string(),
        port: addr.port().into(),
        ..Default::default()
    }
}

fn admin(nodes: MetadataResponse, bootstrap: &str) -> FlussAdmin {
    let cluster = Cluster::from_metadata_response(nodes, None).unwrap();
    let metadata = Arc::new(Metadata::new_for_test(Arc::new(cluster)).with_bootstrap(bootstrap));
    FlussAdmin::new(metadata.connections.clone(), metadata)
}

async fn exchange<T>(server: impl Future<Output = ()>, client: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(server, client).1
    })
    .await
    .expect("Admin RPC exchange timed out")
}

async fn reply_error(stream: &mut TcpStream, mut reply: Vec<u8>, error: FlussError) {
    reply[0] = 1;
    ErrorResponse {
        error_code: error.code(),
        error_message: None,
    }
    .encode(&mut reply)
    .unwrap();
    write_reply(stream, &reply).await;
}

#[tokio::test]
async fn partition_listing_recovers_a_moved_tablet() {
    let empty = listen().await;
    let bootstrap = listen().await;
    let tablet = listen().await;
    let addresses = format!(
        "missing-port,{},{}",
        empty.local_addr().unwrap(),
        bootstrap.local_addr().unwrap()
    );
    let cached = TablePath::new("db", "cached");
    let cluster = build_cluster_with_tables(&[(&cached, 42, 1)], 0);
    let metadata = Arc::new(Metadata::new_for_test(Arc::new(cluster)).with_bootstrap(&addresses));
    let admin = FlussAdmin::new(metadata.connections.clone(), metadata.clone());
    let table = TablePath::new("db", "parts");
    let server = async {
        // Only the second bootstrap knows the tablet's new address.
        let nodes = MetadataResponse {
            coordinator_server: Some(node(&bootstrap)),
            ..Default::default()
        };
        let moved = MetadataResponse {
            tablet_servers: server_metadata(&[1], tablet.local_addr().unwrap().port())
                .tablet_servers,
            ..nodes.clone()
        };
        serve_metadata_as(empty, CoordinatorServer, Ok(nodes.clone())).await;
        // The bootstrap address routes new connections to the replacement backend.
        let mut stale = accept_handshake(&bootstrap, CoordinatorServer, &[MetaData]).await;
        serve_success(&mut stale, MetaData, &nodes).await;
        serve_metadata_as(bootstrap, CoordinatorServer, Ok(moved)).await;
        let mut ts = accept_handshake(&tablet, TabletServer, &[ListPartitionInfos]).await;
        serve_success(
            &mut ts,
            ListPartitionInfos,
            &ListPartitionInfosResponse::default(),
        )
        .await;
    };
    let partitions = exchange(server, admin.list_partition_infos(&table))
        .await
        .unwrap();
    assert!(partitions.is_empty());
    let cluster = metadata.get_cluster();
    assert_eq!(cluster.get_table_path_by_id(42), Some(&cached));
    assert!(cluster.leader_for(&TableBucket::new(42, 0)).is_none());
}

#[tokio::test]
async fn node_discovery_reconnects_to_a_failed_bootstrap_address() {
    let first = listen().await;
    // Exercise multi-address discovery with just one reachable endpoint.
    let addresses = format!("{},127.0.0.1:0", first.local_addr().unwrap());
    let admin = admin(MetadataResponse::default(), &addresses);
    let nodes = MetadataResponse {
        coordinator_server: Some(node(&first)),
        ..Default::default()
    };
    let server = async {
        let mut stale = accept_handshake(&first, CoordinatorServer, &[MetaData]).await;
        let request = read_request(&mut stale, MetaData).await;
        reply_error(&mut stale, request, FlussError::NetworkException).await;
        // Keep the old socket open: only a new connection reaches the recovered backend.
        tokio::select! {
            _ = serve_metadata_as(first, CoordinatorServer, Ok(nodes)) => {}
            Ok(_) = stale.read_u32() => panic!("discovery reused the failed bootstrap connection"),
        }
    };
    exchange(server, async {
        assert!(admin.get_server_nodes().await.is_err());
        admin.get_server_nodes().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn coordinator_only_bootstrap_allows_discovery_but_not_admin_reads() {
    use futures::{StreamExt, stream};

    let listener = listen().await;
    let admin = admin(
        MetadataResponse::default(),
        &listener.local_addr().unwrap().to_string(),
    );
    let nodes = MetadataResponse {
        coordinator_server: Some(node(&listener)),
        ..Default::default()
    };
    // Advertise both RPCs so a misrouted ListDatabases actually reaches this server.
    let server = stream::repeat(())
        .then(|()| accept_handshake(&listener, CoordinatorServer, &[MetaData, ListDatabases]))
        .for_each_concurrent(None, |mut cs| {
            let nodes = &nodes;
            async move {
                while let Ok(1) = cs.peek(&mut [0]).await {
                    serve_success(&mut cs, MetaData, nodes).await;
                }
            }
        });
    let clients = async { tokio::join!(admin.get_server_nodes(), admin.list_databases()) };
    let (discovered, read) = tokio::select! {
        _ = server => unreachable!(),
        result = tokio::time::timeout(Duration::from_secs(5), clients) => result.unwrap(),
    };
    assert!(matches!(&discovered.unwrap()[..], [cs] if cs.server_type() == &CoordinatorServer));
    assert!(read.unwrap_err().is_retriable());
}

#[tokio::test]
async fn failed_discovery_retries_a_read_with_concurrently_updated_metadata() {
    let old = listen().await;
    let new = listen().await;
    let nodes = server_metadata(&[1], old.local_addr().unwrap().port());
    let cluster = Cluster::from_metadata_response(nodes, None).unwrap();
    let metadata = Arc::new(Metadata::new_for_test(Arc::new(cluster)));
    let admin = FlussAdmin::new(metadata.connections.clone(), metadata.clone());
    let server = async {
        let mut ts = accept_handshake(&old, TabletServer, &[DatabaseExists, MetaData]).await;
        let read = read_request(&mut ts, DatabaseExists).await;
        reply_error(&mut ts, read, FlussError::NetworkException).await;
        let discovery = read_request(&mut ts, MetaData).await;
        // Another caller installs the new address before this discovery fails.
        metadata
            .update(server_metadata(&[1], new.local_addr().unwrap().port()))
            .await
            .unwrap();
        reply_error(&mut ts, discovery, FlussError::NetworkException).await;
        let mut ts = accept_handshake(&new, TabletServer, &[DatabaseExists]).await;
        serve_success(
            &mut ts,
            DatabaseExists,
            &DatabaseExistsResponse { exists: true },
        )
        .await;
    };
    exchange(server, async {
        assert!(admin.database_exists("db").await.unwrap())
    })
    .await;
}

#[tokio::test]
async fn concurrent_admin_reads_refresh_once_and_retry_once() {
    let listener = listen().await;
    let nodes = server_metadata(&[1], listener.local_addr().unwrap().port());
    let admin = admin(nodes.clone(), "");
    let found = DatabaseExistsResponse { exists: true };
    let server = async {
        let apis = [DatabaseExists, ListDatabases, MetaData];
        let mut ts = accept_handshake(&listener, TabletServer, &apis).await;
        let denied = read_request(&mut ts, ListDatabases).await;
        reply_error(&mut ts, denied, FlussError::AuthorizationException).await;
        let first = read_request(&mut ts, DatabaseExists).await;
        let second = read_request(&mut ts, DatabaseExists).await;
        for reply in [first, second] {
            reply_error(&mut ts, reply, FlussError::NetworkException).await;
        }
        serve_success(&mut ts, MetaData, &nodes).await;
        serve_success(&mut ts, DatabaseExists, &found).await;
        let retry = read_request(&mut ts, DatabaseExists).await;
        reply_error(&mut ts, retry, FlussError::NetworkException).await;
    };
    exchange(server, async {
        let read = || admin.database_exists("db");
        assert_eq!(
            admin.list_databases().await.unwrap_err().api_error(),
            Some(FlussError::AuthorizationException)
        );
        let (first, second) = tokio::join!(read(), read());
        let (ok, err) = if first.is_ok() {
            (first, second)
        } else {
            (second, first)
        };
        assert!(ok.unwrap());
        assert_eq!(
            err.unwrap_err().api_error(),
            Some(FlussError::NetworkException)
        );
    })
    .await;
}

#[tokio::test]
async fn describe_cluster_retries_a_lost_response_on_the_new_coordinator() {
    let tablet = listen().await;
    let old = listen().await;
    let new = listen().await;
    let mut nodes = server_metadata(&[1], tablet.local_addr().unwrap().port());
    nodes.coordinator_server = Some(node(&old));
    let admin = admin(nodes.clone(), "");
    nodes.coordinator_server = Some(node(&new));
    let server = async {
        let api = ApiKey::DescribeCluster;
        let mut cs = accept_handshake(&old, CoordinatorServer, &[api]).await;
        let denied = read_request(&mut cs, api).await;
        reply_error(&mut cs, denied, FlussError::AuthorizationException).await;
        read_request(&mut cs, api).await;
        drop(cs);
        serve_metadata_as(tablet, TabletServer, Ok(nodes)).await;
        let mut cs = accept_handshake(&new, CoordinatorServer, &[api]).await;
        serve_success(
            &mut cs,
            api,
            &crate::proto::DescribeClusterResponse::default(),
        )
        .await;
    };
    exchange(server, async {
        let denied = admin.describe_cluster().await.unwrap_err();
        assert_eq!(denied.api_error(), Some(FlussError::AuthorizationException));
        admin.describe_cluster().await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn coordinator_mutation_retries_after_connection_refusal() {
    let tablet = listen().await;
    let new = listen().await;
    let old = listen().await;
    let mut nodes = server_metadata(&[1], tablet.local_addr().unwrap().port());
    nodes.coordinator_server = Some(node(&old));
    let admin = admin(nodes.clone(), "");
    nodes.coordinator_server = Some(node(&new));
    let server = async {
        serve_metadata_as(tablet, TabletServer, Ok(nodes)).await;
        let mut cs = accept_handshake(&new, CoordinatorServer, &[DropDatabase]).await;
        serve_success(&mut cs, DropDatabase, &DropDatabaseResponse {}).await;
    };
    drop(old);
    exchange(server, async {
        admin.drop_database("db", false, false).await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn coordinator_mutations_refresh_but_only_replay_a_rejected_request() {
    let tablet = listen().await;
    let old = listen().await;
    let new = listen().await;
    let mut nodes = server_metadata(&[1], tablet.local_addr().unwrap().port());
    nodes.coordinator_server = Some(node(&old));
    let admin = admin(nodes.clone(), "");
    nodes.coordinator_server = Some(node(&new));
    let server = async {
        // The old coordinator takes the mutation, then loses its response.
        let mut first = accept_handshake(&old, CoordinatorServer, &[DropDatabase]).await;
        read_request(&mut first, DropDatabase).await;
        drop(first);
        let mut ts = accept_handshake(&tablet, TabletServer, &[MetaData]).await;
        serve_success(&mut ts, MetaData, &nodes).await;
        let mut cs = accept_handshake(&new, CoordinatorServer, &[DropDatabase]).await;
        let rejected = read_request(&mut cs, DropDatabase).await;
        reply_error(&mut cs, rejected, FlussError::NotCoordinatorLeaderException).await;
        serve_success(&mut ts, MetaData, &nodes).await;
        serve_success(&mut cs, DropDatabase, &DropDatabaseResponse {}).await;
    };
    exchange(server, async {
        let lost = admin.drop_database("ambiguous", false, false).await;
        assert!(matches!(lost, Err(Error::RpcError { .. })));
        admin.drop_database("rejected", false, false).await.unwrap();
    })
    .await;
}
