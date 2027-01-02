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
use crate::client::{FlussAdmin, FlussConnection};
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

fn connection(cached: MetadataResponse, bootstrap: &str) -> FlussConnection {
    let cluster = Cluster::from_metadata_response(cached, None).unwrap();
    let metadata = Metadata::new_for_test(Arc::new(cluster)).with_bootstrap(bootstrap);
    FlussConnection::new_for_test(Arc::new(metadata))
}

async fn exchange<T>(server: impl Future<Output = ()>, client: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(server, client).1
    })
    .await
    .expect("Admin RPC exchange timed out")
}

async fn read_any_request(stream: &mut TcpStream) -> Option<(ApiKey, Vec<u8>)> {
    let len = stream.read_u32().await.ok()? as usize;
    assert!((8..=1024 * 1024).contains(&len));
    let mut request = vec![0; len];
    stream.read_exact(&mut request).await.unwrap();
    let api_key = ApiKey::from(i16::from_be_bytes([request[0], request[1]]));
    let mut reply = vec![0];
    reply.extend_from_slice(&request[4..8]);
    Some((api_key, reply))
}

/// Serves any number of connections and requests.
async fn serve_all(
    listener: TcpListener,
    answer: impl Fn(ApiKey) -> std::result::Result<Vec<u8>, FlussError>,
) {
    use futures::{StreamExt, stream};

    stream::repeat(())
        .then(|()| accept_handshake(&listener, TabletServer, &[MetaData, DatabaseExists]))
        .for_each_concurrent(None, |mut stream| {
            let answer = &answer;
            async move {
                while let Some((api_key, mut reply)) = read_any_request(&mut stream).await {
                    match answer(api_key) {
                        Ok(body) => {
                            reply.extend(body);
                            write_reply(&mut stream, &reply).await;
                        }
                        Err(error) => reply_error(&mut stream, reply, error).await,
                    }
                }
            }
        })
        .await;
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
async fn node_discovery_skips_a_starting_tablet() {
    let tablet = listen().await;
    let bootstrap = listen().await;
    let nodes = MetadataResponse {
        coordinator_server: Some(node(&bootstrap)),
        ..server_metadata(&[1], tablet.local_addr().unwrap().port())
    };
    let addresses = format!(
        "{},{}",
        tablet.local_addr().unwrap(),
        bootstrap.local_addr().unwrap()
    );
    let admin = admin(nodes.clone(), &addresses);
    let server = async {
        // Asked as a known server, then as the first bootstrap address.
        for _ in 0..2 {
            let mut ts = accept_handshake(&tablet, TabletServer, &[MetaData]).await;
            serve_success(&mut ts, MetaData, &MetadataResponse::default()).await;
        }
        serve_metadata_as(bootstrap, CoordinatorServer, Ok(nodes)).await;
    };
    let discovered = exchange(server, admin.get_server_nodes()).await.unwrap();
    assert_eq!(discovered.len(), 2);
}

#[tokio::test]
async fn get_table_retries_a_starting_tablet() {
    let tablet = listen().await;
    let nodes = MetadataResponse {
        coordinator_server: Some(node(&tablet)),
        ..server_metadata(&[1], tablet.local_addr().unwrap().port())
    };
    let table = pb_table_metadata("t", 1, false, vec![]);
    let address = tablet.local_addr().unwrap().to_string();
    let connection = connection(nodes.clone(), &address);
    let server = async {
        let mut ts = accept_handshake(&tablet, TabletServer, &[MetaData]).await;
        // Until it has started, the tablet knows the table but no servers.
        let starting = MetadataResponse {
            table_metadata: vec![table.clone()],
            ..Default::default()
        };
        let started = MetadataResponse {
            table_metadata: vec![table],
            ..nodes.clone()
        };
        serve_success(&mut ts, MetaData, &starting).await;
        // The bootstrap address has its own connection.
        serve_metadata_as(tablet, TabletServer, Ok(nodes)).await;
        serve_success(&mut ts, MetaData, &started).await;
    };
    let path = TablePath::new("db", "t");
    let table = exchange(server, connection.get_table(&path)).await.unwrap();
    assert_eq!(table.get_table_info().table_id, 1);
}

#[tokio::test]
async fn get_table_finds_a_moved_tablet() {
    // The old address belongs to a stale tablet server or to another server by now.
    for old_type in [TabletServer, CoordinatorServer] {
        let old = listen().await;
        let bootstrap = listen().await;
        let tablet = listen().await;
        let address = bootstrap.local_addr().unwrap().to_string();
        let cached = server_metadata(&[1], old.local_addr().unwrap().port());
        let connection = connection(cached, &address);
        let server = async {
            let mut stale = accept_handshake(&old, old_type.clone(), &[MetaData]).await;
            if old_type == TabletServer {
                serve_error(&mut stale, MetaData, FlussError::RequestTimeOut).await;
            }
            let nodes = MetadataResponse {
                coordinator_server: Some(node(&bootstrap)),
                ..server_metadata(&[1], tablet.local_addr().unwrap().port())
            };
            let table = MetadataResponse {
                table_metadata: vec![pb_table_metadata("t", 1, false, vec![])],
                ..nodes.clone()
            };
            serve_metadata_as(bootstrap, CoordinatorServer, Ok(nodes)).await;
            serve_metadata_as(tablet, TabletServer, Ok(table)).await;
        };
        let path = TablePath::new("db", "t");
        exchange(server, connection.get_table(&path)).await.unwrap();
    }
}

#[tokio::test]
async fn get_table_drops_leaders_when_no_tablet_is_left() {
    let bootstrap = listen().await;
    let cached = MetadataResponse {
        table_metadata: vec![pb_table_metadata("t", 1, false, vec![pb_bucket(0)])],
        ..server_metadata(&[1], 0)
    };
    let connection = connection(cached, &bootstrap.local_addr().unwrap().to_string());
    let nodes = MetadataResponse {
        coordinator_server: Some(node(&bootstrap)),
        ..Default::default()
    };
    let server = serve_all(bootstrap, |_| Ok(nodes.encode_to_vec()));
    let path = TablePath::new("db", "t");
    let result = tokio::select! {
        _ = server => unreachable!(),
        result = tokio::time::timeout(Duration::from_secs(5), connection.get_table(&path)) => {
            result.unwrap()
        }
    };
    assert!(result.err().unwrap().is_retriable());
    let cluster = connection.get_metadata().get_cluster();
    assert!(cluster.get_table(&path).is_ok());
    assert!(cluster.leader_for(&TableBucket::new(1, 0)).is_none());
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

#[tokio::test]
async fn read_only_admin_retry_prefers_responding_tablet_server() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    const MIN_REFRESHES: usize = 32;
    let dead1 = listen().await;
    let dead2 = listen().await;
    let healthy = listen().await;
    // Two distinct unavailable addresses remain in refreshed metadata alongside the healthy peer.
    let mut nodes = server_metadata(&[1, 2, 3], 0);
    nodes.tablet_servers[0].port = i32::from(dead1.local_addr().unwrap().port());
    nodes.tablet_servers[1].port = i32::from(dead2.local_addr().unwrap().port());
    nodes.tablet_servers[2].port = i32::from(healthy.local_addr().unwrap().port());
    drop((dead1, dead2));

    let admin = admin(nodes.clone(), "");
    let table = TablePath::new("db", "parts");
    let refreshes = Arc::new(AtomicUsize::new(0));
    let refreshes_seen = Arc::clone(&refreshes);

    let server = async {
        let mut ts =
            accept_handshake(&healthy, TabletServer, &[MetaData, ListPartitionInfos]).await;
        while let Some((api_key, mut reply)) = read_any_request(&mut ts).await {
            match api_key {
                MetaData => {
                    refreshes_seen.fetch_add(1, Ordering::Release);
                    nodes.encode(&mut reply).unwrap();
                }
                ListPartitionInfos => {
                    ListPartitionInfosResponse::default()
                        .encode(&mut reply)
                        .unwrap();
                }
                other => panic!("unexpected Admin API key: {other:?}"),
            }
            write_reply(&mut ts, &reply).await;
        }
    };

    let client = async {
        while refreshes.load(Ordering::Acquire) < MIN_REFRESHES {
            let partitions = admin.list_partition_infos(&table).await.unwrap();
            assert!(partitions.is_empty());
        }
    };

    tokio::select! {
        _ = server => unreachable!("server loop should stay alive for the test"),
        result = tokio::time::timeout(Duration::from_secs(5), client) => result.unwrap(),
    }
}

#[tokio::test]
async fn read_only_admin_retry_ignores_responding_tablet_with_failed_address() {
    let failed = listen().await;
    let healthy = listen().await;
    let initial = server_metadata(&[1], failed.local_addr().unwrap().port());
    let mut refreshed = initial.clone();
    refreshed.tablet_servers.push(PbServerNode {
        node_id: 2,
        ..node(&healthy)
    });
    let admin = admin(initial, "");
    let table = TablePath::new("db", "parts");

    let server = async {
        let mut ts1 =
            accept_handshake(&failed, TabletServer, &[ListPartitionInfos, MetaData]).await;
        let first = read_request(&mut ts1, ListPartitionInfos).await;
        reply_error(&mut ts1, first, FlussError::NetworkException).await;
        serve_success(&mut ts1, MetaData, &refreshed).await;
        let mut ts2 = accept_handshake(&healthy, TabletServer, &[ListPartitionInfos]).await;
        serve_success(
            &mut ts2,
            ListPartitionInfos,
            &ListPartitionInfosResponse::default(),
        )
        .await;
    };

    let partitions = exchange(server, admin.list_partition_infos(&table))
        .await
        .unwrap();
    assert!(partitions.is_empty());
}

#[tokio::test]
async fn read_only_admin_retry_ignores_stale_responding_tablet() {
    let failed = listen().await;
    let stale = listen().await;
    let moved = listen().await;
    let initial = server_metadata(&[1], failed.local_addr().unwrap().port());
    let stale_nodes = server_metadata(&[2], stale.local_addr().unwrap().port());
    let moved_nodes = server_metadata(&[2], moved.local_addr().unwrap().port());
    let cluster = Cluster::from_metadata_response(initial, None).unwrap();
    let metadata = Arc::new(Metadata::new_for_test(Arc::new(cluster)));
    let admin = FlussAdmin::new(metadata.connections.clone(), metadata.clone());
    let table = TablePath::new("db", "parts");

    let server = async {
        let mut ts1 = accept_handshake(&failed, TabletServer, &[ListPartitionInfos]).await;
        let first = read_request(&mut ts1, ListPartitionInfos).await;
        // Switch cached metadata to TS2's old address so discovery asks TS2 instead of TS1.
        metadata.update(stale_nodes).await.unwrap();
        reply_error(&mut ts1, first, FlussError::NetworkException).await;
        serve_metadata_as(stale, TabletServer, Ok(moved_nodes)).await;
        let mut ts2 = accept_handshake(&moved, TabletServer, &[ListPartitionInfos]).await;
        serve_success(
            &mut ts2,
            ListPartitionInfos,
            &ListPartitionInfosResponse::default(),
        )
        .await;
    };

    let partitions = exchange(server, admin.list_partition_infos(&table))
        .await
        .unwrap();
    assert!(partitions.is_empty());
}

#[tokio::test]
async fn read_only_admin_retry_excludes_failed_address_not_server_id() {
    const ROUNDS: usize = 20;
    let bootstrap = listen().await;
    let healthy = listen().await;
    let only_dead = server_metadata(&[1], 0);
    let mut refreshed = server_metadata(&[1, 2], 0);
    refreshed.tablet_servers[0].port = i32::from(healthy.local_addr().unwrap().port());

    let cluster = Cluster::from_metadata_response(only_dead.clone(), None).unwrap();
    let metadata = Arc::new(
        Metadata::new_for_test(Arc::new(cluster))
            .with_bootstrap(&bootstrap.local_addr().unwrap().to_string()),
    );
    let admin = FlussAdmin::new(metadata.connections.clone(), metadata.clone());
    let table = TablePath::new("db", "parts");

    let server = async {
        let serve_bootstrap = async {
            let mut bs = accept_handshake(&bootstrap, CoordinatorServer, &[MetaData]).await;
            for _ in 0..ROUNDS {
                serve_success(&mut bs, MetaData, &refreshed).await;
            }
        };
        let serve_healthy = async {
            for _ in 0..ROUNDS {
                let mut ts = accept_handshake(&healthy, TabletServer, &[ListPartitionInfos]).await;
                serve_success(
                    &mut ts,
                    ListPartitionInfos,
                    &ListPartitionInfosResponse::default(),
                )
                .await;
            }
        };
        tokio::join!(serve_bootstrap, serve_healthy);
    };

    exchange(server, async {
        for _ in 0..ROUNDS {
            metadata.update(only_dead.clone()).await.unwrap();
            let partitions = admin.list_partition_infos(&table).await.unwrap();
            assert!(partitions.is_empty());
        }
    })
    .await;
}
