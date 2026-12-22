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
mod writer_id_recovery_test {
    use crate::integration::fluss_cluster::FlussTestingClusterBuilder;
    use crate::integration::utils::{
        DEFAULT_POLL_TIMEOUT, create_table, poll_until_count, wait_for_cluster_ready_with_config,
        wait_for_table_ready,
    };
    use fluss::client::EARLIEST_OFFSET;
    use fluss::config::Config;
    use fluss::error::FlussError;
    use fluss::metadata::{DataTypes, Schema, TableDescriptor, TablePath};
    use fluss::row::{DataGetters, GenericRow};
    use std::collections::HashMap;
    use std::time::Duration;

    fn make_row(id: i32, val: &str) -> GenericRow<'static> {
        let mut row = GenericRow::new(2);
        row.set_field(0, id);
        row.set_field(1, val.to_string());
        row
    }

    fn make_key(id: i32) -> GenericRow<'static> {
        let mut row = GenericRow::new(2);
        row.set_field(0, id);
        row
    }

    async fn wait_for_tablet_writer_expiry<T, F, Fut>(
        control_writers: Vec<T>,
        deadline: tokio::time::Instant,
        label: &str,
        mut probe: F,
    ) where
        F: FnMut(usize, T) -> Fut,
        Fut: std::future::Future<Output = fluss::error::Result<()>>,
    {
        for (idx, writer) in control_writers.into_iter().enumerate() {
            let result = tokio::time::timeout_at(deadline, probe(idx, writer))
                .await
                .unwrap_or_else(|_| panic!("timed out probing {label} writer expiry"));
            match result {
                Err(err) if err.api_error() == Some(FlussError::OutOfOrderSequenceException) => {
                    return;
                }
                Ok(()) => {
                    let sleep_until =
                        (tokio::time::Instant::now() + Duration::from_millis(500)).min(deadline);
                    tokio::time::sleep_until(sleep_until).await;
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "server did not expire {label} tablet writer state within deadline"
                    );
                }
                Err(err) => panic!("unexpected {label} control writer error: {err}"),
            }
        }
        panic!("server did not expire idle {label} writer state within timeout");
    }

    #[tokio::test]
    async fn test_recover_idle_writer_on_log_and_pk_tables() {
        let mut conf = HashMap::new();
        conf.insert(
            "server.writer-id.expiration-time".to_string(),
            "2s".to_string(),
        );
        conf.insert(
            "server.writer-id.expiration-check-interval".to_string(),
            "500ms".to_string(),
        );
        let cluster = scopeguard::guard(
            FlussTestingClusterBuilder::new_with_cluster_conf(
                format!(
                    "wid-rec-{}",
                    &uuid::Uuid::new_v4().simple().to_string()[..12]
                ),
                &conf,
            )
            .with_port(20323)
            .build()
            .await,
            |cluster| cluster.stop(),
        );

        let recovery_config = Config {
            bootstrap_servers: cluster.plaintext_bootstrap_servers().to_string(),
            writer_enable_idempotence: true,
            writer_recover_on_out_of_order_sequence: true,
            ..Config::default()
        };
        wait_for_cluster_ready_with_config(&cluster, recovery_config.clone()).await;

        let control_config = Config {
            bootstrap_servers: cluster.plaintext_bootstrap_servers().to_string(),
            writer_enable_idempotence: true,
            writer_recover_on_out_of_order_sequence: false,
            ..Config::default()
        };
        let log_connection = cluster.connect_with_retry(recovery_config.clone()).await;
        let pk_connection = cluster.connect_with_retry(recovery_config).await;
        let admin = log_connection.get_admin().unwrap();
        admin
            .create_database("writer_id_recovery", None, true)
            .await
            .unwrap();

        let log_path = TablePath::new("writer_id_recovery", "idle_log");
        let log_descriptor = TableDescriptor::builder()
            .schema(
                Schema::builder()
                    .column("id", DataTypes::int())
                    .column("val", DataTypes::string())
                    .build()
                    .unwrap(),
            )
            .distributed_by(Some(1), vec![])
            .build()
            .unwrap();
        create_table(&admin, &log_path, &log_descriptor).await;
        wait_for_table_ready(&admin, &log_path).await;

        let pk_path = TablePath::new("writer_id_recovery", "idle_pk");
        let pk_descriptor = TableDescriptor::builder()
            .schema(
                Schema::builder()
                    .column("id", DataTypes::int())
                    .column("val", DataTypes::string())
                    .primary_key(vec!["id"])
                    .unwrap()
                    .build()
                    .unwrap(),
            )
            .distributed_by(Some(1), vec![])
            .build()
            .unwrap();
        create_table(&admin, &pk_path, &pk_descriptor).await;
        wait_for_table_ready(&admin, &pk_path).await;

        let log_table = log_connection.get_table(&log_path).await.unwrap();
        let append_writer = log_table.new_append().unwrap().create_writer().unwrap();
        append_writer
            .append(&make_row(1, "before"))
            .unwrap()
            .await
            .unwrap();
        let log_wid_before = log_connection.writer_id().expect("log writer ID allocated");

        let pk_table = pk_connection.get_table(&pk_path).await.unwrap();
        let upsert_writer = pk_table.new_upsert().unwrap().create_writer().unwrap();
        upsert_writer
            .upsert(&make_row(7, "v1"))
            .unwrap()
            .await
            .unwrap();
        let pk_wid_before = pk_connection.writer_id().expect("pk writer ID allocated");
        assert_ne!(log_wid_before, pk_wid_before);

        let mut log_control_writers = Vec::new();
        let mut pk_control_writers = Vec::new();
        for i in 0..8 {
            let log_ctrl_conn = cluster.connect_with_retry(control_config.clone()).await;
            let log_ctrl_table = log_ctrl_conn.get_table(&log_path).await.unwrap();
            let log_ctrl_writer = log_ctrl_table
                .new_append()
                .unwrap()
                .create_writer()
                .unwrap();
            log_ctrl_writer
                .append(&make_row(100 + i, "control_before"))
                .unwrap()
                .await
                .unwrap();
            drop(log_ctrl_table);
            log_control_writers.push((log_ctrl_conn, log_ctrl_writer));

            let pk_ctrl_conn = cluster.connect_with_retry(control_config.clone()).await;
            let pk_ctrl_table = pk_ctrl_conn.get_table(&pk_path).await.unwrap();
            let pk_ctrl_writer = pk_ctrl_table.new_upsert().unwrap().create_writer().unwrap();
            pk_ctrl_writer
                .upsert(&make_row(100 + i, "control_before"))
                .unwrap()
                .await
                .unwrap();
            drop(pk_ctrl_table);
            pk_control_writers.push((pk_ctrl_conn, pk_ctrl_writer));
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        wait_for_tablet_writer_expiry(
            log_control_writers,
            deadline,
            "log",
            |idx, (_ctrl_conn, ctrl_writer)| async move {
                ctrl_writer
                    .append(&make_row(200 + idx as i32, "probe"))
                    .unwrap()
                    .await
            },
        )
        .await;
        wait_for_tablet_writer_expiry(
            pk_control_writers,
            deadline,
            "pk",
            |idx, (_ctrl_conn, ctrl_writer)| async move {
                ctrl_writer
                    .upsert(&make_row(200 + idx as i32, "probe"))
                    .unwrap()
                    .await
            },
        )
        .await;

        let log_ack_1 = append_writer
            .append(&make_row(2, "after_recovery"))
            .unwrap();
        append_writer.flush().await.unwrap();
        log_ack_1.await.unwrap();
        let log_wid_after = log_connection
            .writer_id()
            .expect("log writer ID after recovery");
        assert!(
            log_wid_after > log_wid_before,
            "expected log writer ID rotation: before={log_wid_before}, after={log_wid_after}"
        );

        let log_ack_2 = append_writer.append(&make_row(3, "next")).unwrap();
        append_writer.flush().await.unwrap();
        log_ack_2.await.unwrap();

        let scanner = log_table.new_scan().create_log_scanner().unwrap();
        scanner.subscribe(0, EARLIEST_OFFSET).await.unwrap();
        let rows: Vec<(i32, String)> = poll_until_count(
            3,
            DEFAULT_POLL_TIMEOUT,
            Duration::from_millis(500),
            async |timeout| {
                scanner
                    .poll(timeout)
                    .await
                    .unwrap()
                    .into_iter()
                    .filter_map(|record| {
                        let row = record.row();
                        let id = row.get_int(0).unwrap();
                        (id < 100).then(|| (id, row.get_string(1).unwrap().to_string()))
                    })
                    .collect()
            },
        )
        .await;
        assert_eq!(
            rows,
            vec![
                (1, "before".to_string()),
                (2, "after_recovery".to_string()),
                (3, "next".to_string()),
            ]
        );

        let pk_ack_1 = upsert_writer.upsert(&make_row(7, "v2")).unwrap();
        upsert_writer.flush().await.unwrap();
        pk_ack_1.await.unwrap();
        let pk_wid_after = pk_connection
            .writer_id()
            .expect("pk writer ID after recovery");
        assert!(
            pk_wid_after > pk_wid_before,
            "expected pk writer ID rotation: before={pk_wid_before}, after={pk_wid_after}"
        );

        let pk_ack_2 = upsert_writer.upsert(&make_row(8, "v3")).unwrap();
        upsert_writer.flush().await.unwrap();
        pk_ack_2.await.unwrap();

        let lookuper = pk_table.new_lookup().unwrap().create_lookuper().unwrap();
        let res7 = lookuper.lookup(&make_key(7)).await.unwrap();
        let row7 = res7.get_single_row().unwrap().expect("key 7 should exist");
        assert_eq!(row7.get_string(1).unwrap(), "v2");

        let res8 = lookuper.lookup(&make_key(8)).await.unwrap();
        let row8 = res8.get_single_row().unwrap().expect("key 8 should exist");
        assert_eq!(row8.get_string(1).unwrap(), "v3");
    }
}
