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

#[cfg(test)]
mod tls_test {
    use crate::integration::fluss_cluster::{FlussTestingCluster, FlussTestingClusterBuilder};
    use crate::integration::utils::{
        DEFAULT_POLL_TIMEOUT, create_table, get_shared_cluster, poll_until_count,
        server_predates_1_0, wait_for_cluster_ready_with_config, wait_for_table_ready,
    };
    use arrow::array::record_batch;
    use fluss::client::{EARLIEST_OFFSET, FlussConnection};
    use fluss::config::Config;
    use fluss::error::FlussError;
    use fluss::metadata::{DataTypes, Schema, TableDescriptor, TablePath};
    use fluss::row::DataGetters;
    use std::time::{Duration, Instant};

    /// Creates a table, writes three rows and reads them back.
    async fn write_and_read(cluster: &FlussTestingCluster, config: Config, table: &str) {
        let connection = cluster.connect_with_retry(config).await;
        let admin = connection.get_admin().unwrap();
        admin.create_database("tls", None, true).await.unwrap();
        let table_path = TablePath::new("tls", table);
        let descriptor = TableDescriptor::builder()
            .schema(
                Schema::builder()
                    .column("id", DataTypes::int())
                    .build()
                    .unwrap(),
            )
            .distributed_by(Some(1), vec![])
            .build()
            .unwrap();
        create_table(&admin, &table_path, &descriptor).await;
        wait_for_table_ready(&admin, &table_path).await;

        let table = connection.get_table(&table_path).await.unwrap();
        let writer = table.new_append().unwrap().create_writer().unwrap();
        writer
            .append_arrow_batch(record_batch!(("id", Int32, [1, 2, 3])).unwrap())
            .unwrap();
        writer.flush().await.unwrap();

        let scanner = table.new_scan().create_log_scanner().unwrap();
        scanner.subscribe(0, EARLIEST_OFFSET).await.unwrap();
        let mut ids = poll_until_count(
            3,
            DEFAULT_POLL_TIMEOUT,
            Duration::from_millis(500),
            async |timeout| {
                scanner
                    .poll(timeout)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|record| record.row().get_int(0).unwrap())
                    .collect()
            },
        )
        .await;
        ids.sort();
        assert_eq!(ids, [1, 2, 3]);
    }

    /// Asserts that connecting fails with `AuthenticateException` without retrying until the
    /// connect timeout.
    async fn assert_rejected(config: Config, reason: &str) {
        let connect_timeout = Duration::from_millis(config.connect_timeout_ms);
        let started = Instant::now();
        let error = FlussConnection::new(config)
            .await
            .err()
            .expect("the connection must fail");
        assert_eq!(
            error.api_error(),
            Some(FlussError::AuthenticateException),
            "{error}"
        );
        assert!(error.to_string().contains(reason), "{error}");
        assert!(
            started.elapsed() < connect_timeout,
            "took {:?}: {error}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn test_tls_and_mtls() {
        if server_predates_1_0() {
            return;
        }
        let cluster = scopeguard::guard(
            FlussTestingClusterBuilder::new(format!("tls-{}", uuid::Uuid::new_v4().simple()))
                // Clear of the ports of the other dedicated clusters, 19323 to 19924 for their two
                // listeners and tablet servers.
                .with_port(20123)
                .with_tls()
                .build()
                .await,
            // Runs while a failed check unwinds, too.
            |cluster| cluster.stop(),
        );
        // The coordinator accepts connections before the tablet server registers.
        wait_for_cluster_ready_with_config(&cluster, cluster.tls_config()).await;
        let certificates = cluster.tls_certificates().unwrap();
        let path = |file: std::path::PathBuf| Some(file.to_string_lossy().into_owned());

        // Both configurations bootstrap by `localhost`, the only name in the server certificate.
        write_and_read(&cluster, cluster.tls_config(), "tls_only").await;
        write_and_read(&cluster, cluster.mtls_config(), "mtls").await;

        let without_client_certificate = Config {
            bootstrap_servers: cluster.mtls_config().bootstrap_servers,
            ..cluster.tls_config()
        };
        assert_rejected(without_client_certificate, "CertificateRequired").await;

        let untrusted_server = Config {
            security_ssl_ca_path: path(certificates.other_ca()),
            ..cluster.tls_config()
        };
        assert_rejected(untrusted_server, "UnknownIssuer").await;

        let by_ip_address = Config {
            bootstrap_servers: cluster
                .tls_config()
                .bootstrap_servers
                .replace("localhost", "127.0.0.1"),
            ..cluster.tls_config()
        };
        assert_rejected(by_ip_address, "not valid for name").await;

        // The plaintext listener answers the TLS client hello with bytes that are not a TLS
        // record.
        let plaintext_listener = Config {
            bootstrap_servers: get_shared_cluster()
                .plaintext_bootstrap_servers()
                .replace("127.0.0.1", "localhost"),
            ..cluster.tls_config()
        };
        assert_rejected(plaintext_listener, "security.ssl.enabled.listeners").await;

        // The TLS listener answers a plaintext client with a connection-level error frame.
        let plaintext_client = Config {
            bootstrap_servers: cluster.tls_config().bootstrap_servers,
            ..Config::default()
        };
        assert_rejected(plaintext_client, "requires TLS").await;
    }
}
