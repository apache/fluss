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

    fn make_row(id: i32, val: Option<&str>) -> GenericRow<'static> {
        let mut row = GenericRow::new(2);
        row.set_field(0, id);
        if let Some(v) = val {
            row.set_field(1, v.to_string());
        }
        row
    }

    async fn create_test_table(admin: &fluss::client::FlussAdmin, path: &TablePath, pk: bool) {
        let mut schema = Schema::builder()
            .column("id", DataTypes::int())
            .column("val", DataTypes::string());
        if pk {
            schema = schema.primary_key(vec!["id"]).unwrap();
        }
        let descriptor = TableDescriptor::builder()
            .schema(schema.build().unwrap())
            .distributed_by(Some(1), vec![])
            .build()
            .unwrap();
        create_table(admin, path, &descriptor).await;
        wait_for_table_ready(admin, path).await;
    }

    async fn wait_for_expiry<T, F, Fut>(
        writers: Vec<T>,
        deadline: tokio::time::Instant,
        label: &str,
        mut probe: F,
    ) where
        F: FnMut(usize, T) -> Fut,
        Fut: std::future::Future<Output = fluss::error::Result<()>>,
    {
        let total = writers.len();
        for (idx, writer) in writers.into_iter().enumerate() {
            let res = tokio::time::timeout_at(deadline, probe(idx, writer))
                .await
                .unwrap_or_else(|_| panic!("timed out probing {label} writer expiry"));
            match res {
                Err(e) if e.api_error() == Some(FlussError::OutOfOrderSequenceException) => return,
                Ok(()) => {
                    if idx + 1 < total {
                        let now = tokio::time::Instant::now();
                        assert!(now < deadline, "{label} expiry");
                        let remaining = deadline.saturating_duration_since(now);
                        let probes_left = (total - idx - 1) as u32;
                        let step = (remaining / probes_left)
                            .clamp(Duration::from_millis(500), Duration::from_secs(2));
                        tokio::time::sleep_until((now + step).min(deadline)).await;
                    }
                }
                Err(e) => panic!("unexpected {label} control writer error: {e}"),
            }
        }
        panic!("server did not expire idle {label} writer state within timeout");
    }

    #[tokio::test]
    async fn test_recover_idle_writer_on_log_and_pk_tables() {
        let conf = HashMap::from([
            ("server.writer-id.expiration-time".into(), "2s".into()),
            (
                "server.writer-id.expiration-check-interval".into(),
                "500ms".into(),
            ),
        ]);
        let cluster = scopeguard::guard(
            FlussTestingClusterBuilder::new_with_cluster_conf(
                format!(
                    "wid-rec-{}",
                    &uuid::Uuid::new_v4().simple().to_string()[..12]
                ),
                &conf,
            )
            .with_port(20523)
            .build()
            .await,
            |c| c.stop(),
        );

        let bootstrap = cluster.plaintext_bootstrap_servers().to_string();
        let make_cfg = |recover| Config {
            bootstrap_servers: bootstrap.clone(),
            writer_enable_idempotence: true,
            writer_recover_on_out_of_order_sequence: recover,
            ..Config::default()
        };
        wait_for_cluster_ready_with_config(&cluster, make_cfg(true)).await;

        let log_conn = cluster.connect_with_retry(make_cfg(true)).await;
        let pk_conn = cluster.connect_with_retry(make_cfg(true)).await;
        let admin = log_conn.get_admin().unwrap();
        admin
            .create_database("writer_id_recovery", None, true)
            .await
            .unwrap();

        let log_path = TablePath::new("writer_id_recovery", "idle_log");
        let pk_path = TablePath::new("writer_id_recovery", "idle_pk");
        create_test_table(&admin, &log_path, false).await;
        create_test_table(&admin, &pk_path, true).await;

        let log_table = log_conn.get_table(&log_path).await.unwrap();
        let append_writer = log_table.new_append().unwrap().create_writer().unwrap();
        append_writer
            .append(&make_row(1, Some("before")))
            .unwrap()
            .await
            .unwrap();
        let log_wid_before = log_conn.writer_id().expect("log writer ID");

        let pk_table = pk_conn.get_table(&pk_path).await.unwrap();
        let upsert_writer = pk_table.new_upsert().unwrap().create_writer().unwrap();
        upsert_writer
            .upsert(&make_row(7, Some("v1")))
            .unwrap()
            .await
            .unwrap();
        let pk_wid_before = pk_conn.writer_id().expect("pk writer ID");
        assert_ne!(log_wid_before, pk_wid_before);

        let (mut log_ctrls, mut pk_ctrls) = (Vec::new(), Vec::new());
        for i in 0..6 {
            let c1 = cluster.connect_with_retry(make_cfg(false)).await;
            let w1 = c1
                .get_table(&log_path)
                .await
                .unwrap()
                .new_append()
                .unwrap()
                .create_writer()
                .unwrap();
            w1.append(&make_row(100 + i, Some("ctrl")))
                .unwrap()
                .await
                .unwrap();
            log_ctrls.push((c1, w1));

            let c2 = cluster.connect_with_retry(make_cfg(false)).await;
            let w2 = c2
                .get_table(&pk_path)
                .await
                .unwrap()
                .new_upsert()
                .unwrap()
                .create_writer()
                .unwrap();
            w2.upsert(&make_row(100 + i, Some("ctrl")))
                .unwrap()
                .await
                .unwrap();
            pk_ctrls.push((c2, w2));
        }

        tokio::time::sleep(Duration::from_millis(2_100)).await;
        let log_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let pk_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        tokio::join!(
            wait_for_expiry(log_ctrls, log_deadline, "log", |i, (_c, w)| async move {
                w.append(&make_row(200 + i as i32, Some("probe")))
                    .unwrap()
                    .await
            }),
            wait_for_expiry(pk_ctrls, pk_deadline, "pk", |i, (_c, w)| async move {
                w.upsert(&make_row(200 + i as i32, Some("probe")))
                    .unwrap()
                    .await
            }),
        );

        for (id, val) in [(2, "after_recovery"), (3, "next")] {
            let ack = append_writer.append(&make_row(id, Some(val))).unwrap();
            append_writer.flush().await.unwrap();
            ack.await.unwrap();
        }
        assert!(log_conn.writer_id().unwrap() > log_wid_before);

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
                    .filter_map(|r| {
                        let id = r.row().get_int(0).unwrap();
                        (id < 100).then(|| (id, r.row().get_string(1).unwrap().to_string()))
                    })
                    .collect()
            },
        )
        .await;
        assert_eq!(
            rows,
            vec![
                (1, "before".into()),
                (2, "after_recovery".into()),
                (3, "next".into()),
            ]
        );

        for (id, val) in [(7, "v2"), (8, "v3")] {
            let ack = upsert_writer.upsert(&make_row(id, Some(val))).unwrap();
            upsert_writer.flush().await.unwrap();
            ack.await.unwrap();
        }
        assert!(pk_conn.writer_id().unwrap() > pk_wid_before);

        let lookuper = pk_table.new_lookup().unwrap().create_lookuper().unwrap();
        for (id, expected) in [(7, "v2"), (8, "v3")] {
            let res = lookuper.lookup(&make_row(id, None)).await.unwrap();
            let row = res.get_single_row().unwrap().expect("key should exist");
            assert_eq!(row.get_string(1).unwrap(), expected);
        }
    }
}
