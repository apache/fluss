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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![cfg(feature = "integration_tests")]

#[path = "../../fluss-lake/tests/support/mod.rs"]
mod support;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::datasource::MemTable;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::collect;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::{assert_batches_eq, assert_batches_sorted_eq};
use fluss::client::FlussConnection;
use fluss::config::Config;
use fluss::metadata::{
    AddColumn, AlterConfig, AlterConfigOpType, AlterTableChanges, ColumnPositionType, DataTypes,
    Schema, SchemaBuilder, TableDescriptor, TablePath,
};
use fluss::row::GenericRow;
use fluss_datafusion::{FlussCatalogProvider, register_fluss};
use futures::{FutureExt, StreamExt, stream};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

async fn session() -> (
    SessionContext,
    Arc<FlussConnection>,
    Arc<FlussCatalogProvider>,
) {
    let connection = support::get_shared_cluster().get_fluss_connection().await;
    let connection = Arc::new(connection);
    let config = SessionConfig::new()
        .with_target_partitions(2)
        .with_information_schema(true);
    let ctx = SessionContext::new_with_config(config);
    let catalog = register_fluss(&ctx, "fluss", connection.clone())
        .await
        .unwrap();
    (ctx, connection, catalog)
}

fn orders_schema() -> SchemaBuilder {
    Schema::builder()
        .column("id", DataTypes::int())
        .column("region", DataTypes::string())
        .column("price", DataTypes::double())
        .column("created", DataTypes::timestamp_with_precision(3))
}

async fn create_table(connection: &FlussConnection, name: &str, descriptor: TableDescriptor) {
    let admin = connection.get_admin().unwrap();
    support::create_table(&admin, &TablePath::new("fluss", name), &descriptor).await;
}

async fn create_log_table(connection: &FlussConnection, name: &str) {
    let descriptor = TableDescriptor::builder()
        .schema(orders_schema().build().unwrap())
        .distributed_by(Some(4), vec!["id".to_string()])
        .partitioned_by(vec!["region"])
        .build()
        .unwrap();
    create_table(connection, name, descriptor).await;
}

async fn query(ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>> {
    ctx.sql(sql).await?.collect().await
}

async fn insert_orders(ctx: &SessionContext, table: &str) {
    let inserted = query(
        ctx,
        &format!(
            "INSERT INTO fluss.fluss.{table} VALUES
             (1, 'eu', 10.5, TIMESTAMP '2026-12-01 10:00:00'),
             (2, 'us', 20.0, TIMESTAMP '2026-12-02 10:00:00'),
             (3, 'eu', NULL, TIMESTAMP '2026-12-03 10:00:00'),
             (4, 'us', 40.0, NULL)"
        ),
    )
    .await
    .unwrap();
    assert_batches_eq!(
        [
            "+-------+",
            "| count |",
            "+-------+",
            "| 4     |",
            "+-------+"
        ],
        &inserted
    );
}

async fn explain(ctx: &SessionContext, sql: &str) -> String {
    let plan = query(ctx, &format!("EXPLAIN FORMAT INDENT {sql}")).await;
    pretty_format_batches(&plan.unwrap()).unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn inserted_rows_can_be_queried() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_query").await;
    insert_orders(&ctx, "test_df_query").await;

    assert_batches_sorted_eq!(
        [
            "+----+--------+-------+---------------------+",
            "| id | region | price | created             |",
            "+----+--------+-------+---------------------+",
            "| 1  | eu     | 10.5  | 2026-12-01T10:00:00 |",
            "| 2  | us     | 20.0  | 2026-12-02T10:00:00 |",
            "| 3  | eu     |       | 2026-12-03T10:00:00 |",
            "| 4  | us     | 40.0  |                     |",
            "+----+--------+-------+---------------------+",
        ],
        &query(&ctx, "SELECT * FROM fluss.fluss.test_df_query")
            .await
            .unwrap()
    );
    assert_batches_eq!(
        [
            "+----------+",
            "| count(*) |",
            "+----------+",
            "| 4        |",
            "+----------+"
        ],
        &query(&ctx, "SELECT count(*) FROM fluss.fluss.test_df_query")
            .await
            .unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn supported_filters_are_pushed_down() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_filter").await;
    insert_orders(&ctx, "test_df_filter").await;

    let sql = "SELECT id FROM fluss.fluss.test_df_filter
               WHERE region = 'eu' AND created >= TIMESTAMP '2026-12-02 00:00:00'";
    let plan = explain(&ctx, sql).await;
    assert!(plan.contains("filters=[region = "), "{plan}");
    assert!(!plan.contains("price"), "{plan}");
    // One non-empty bucket per id in the matching partition.
    assert!(plan.contains("splits=2"), "{plan}");
    assert!(plan.contains("FilterExec"), "{plan}");
    assert_batches_eq!(
        ["+----+", "| id |", "+----+", "| 3  |", "+----+"],
        &query(&ctx, sql).await.unwrap()
    );

    let sql = "SELECT id FROM fluss.fluss.test_df_filter WHERE CAST(price AS INT) = 10";
    let plan = explain(&ctx, sql).await;
    assert!(!plan.contains("filters="), "{plan}");
    assert_batches_eq!(
        ["+----+", "| id |", "+----+", "| 1  |", "+----+"],
        &query(&ctx, sql).await.unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn pushed_filters_keep_the_same_rows_as_datafusion() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_same_rows").await;
    insert_orders(&ctx, "test_df_same_rows").await;
    let rows = query(&ctx, "SELECT * FROM fluss.fluss.test_df_same_rows").await;
    let rows = rows.unwrap();
    let in_memory = MemTable::try_new(rows[0].schema(), vec![rows]).unwrap();
    ctx.register_table("in_memory", Arc::new(in_memory))
        .unwrap();

    for filter in [
        "id > 2",
        "3 >= id",
        "id <> 2",
        "id BETWEEN 2 AND 3",
        "id IN (1, 4)",
        "id NOT IN (1, 4)",
        "region = 'us'",
        "region < 'f'",
        "created < TIMESTAMP '2026-12-02 10:00:00'",
        "created IS NULL",
        "created IS NOT NULL",
        "id = 1 OR (region = 'us' AND created IS NULL)",
        "NOT (region = 'eu' AND created > TIMESTAMP '2026-12-02 00:00:00')",
    ] {
        let sql = |table| format!("SELECT id FROM {table} WHERE {filter} ORDER BY id");
        let pushed = sql("fluss.fluss.test_df_same_rows");
        let plan = explain(&ctx, &pushed).await;
        assert!(plan.contains("filters=["), "{plan}");
        let actual = query(&ctx, &pushed).await.unwrap();
        let expected = query(&ctx, &sql("in_memory")).await.unwrap();
        assert_eq!(
            pretty_format_batches(&actual).unwrap().to_string(),
            pretty_format_batches(&expected).unwrap().to_string(),
            "{filter}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_planned_query_survives_an_added_column() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_added_column").await;
    insert_orders(&ctx, "test_df_added_column").await;

    let sql = "SELECT * FROM fluss.fluss.test_df_added_column";
    let before = ctx.sql(sql).await.unwrap();
    let changes = AlterTableChanges {
        add_columns: vec![AddColumn {
            column_name: "note".to_string(),
            data_type_json: br#"{"type":"STRING"}"#.to_vec(),
            comment: None,
            position: ColumnPositionType::Last,
        }],
        ..Default::default()
    };
    let table_path = TablePath::new("fluss", "test_df_added_column");
    let admin = connection.get_admin().unwrap();
    admin
        .alter_table(&table_path, false, changes)
        .await
        .unwrap();

    let batches = before.collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    assert_eq!(batches[0].num_columns(), 4);
    let batches = query(&ctx, sql).await.unwrap();
    assert_eq!(batches[0].num_columns(), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_planned_query_ignores_later_rows() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_bounded").await;
    insert_orders(&ctx, "test_df_bounded").await;

    let sql = "SELECT id FROM fluss.fluss.test_df_bounded";
    let plan = ctx.sql(sql).await.unwrap();
    let plan = plan.create_physical_plan().await.unwrap();
    insert_orders(&ctx, "test_df_bounded").await;

    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    let batches = query(&ctx, sql).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 8);
}

/// Runs on a single thread, which a blocking append would take from the writer.
#[tokio::test]
async fn an_insert_can_exceed_the_write_buffer() {
    let (ctx, connection, _) = session().await;
    // Each open bucket reserves a batch of 2 MB, and the buffer has 64 MB.
    let schema = Schema::builder().column("id", DataTypes::bigint());
    let descriptor = TableDescriptor::builder()
        .schema(schema.build().unwrap())
        .distributed_by(Some(40), vec!["id".to_string()])
        .build()
        .unwrap();
    create_table(&connection, "test_df_many_buckets", descriptor).await;

    let insert = "INSERT INTO fluss.fluss.test_df_many_buckets SELECT value FROM range(0, 1000)";
    query(&ctx, insert).await.unwrap();
    let batches = query(&ctx, "SELECT * FROM fluss.fluss.test_df_many_buckets")
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        1000
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_insert_returns_the_error() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_failed_insert").await;

    let error = query(
        &ctx,
        "INSERT INTO fluss.fluss.test_df_failed_insert VALUES (1, 'not a partition', 1.0, NULL)",
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("not a partition"), "{error}");
}

/// Returns one batch and then stays idle.
#[derive(Debug)]
struct IdleInput(RecordBatch);

impl PartitionStream for IdleInput {
    fn schema(&self) -> &SchemaRef {
        self.0.schema_ref()
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batches = stream::iter([Ok(self.0.clone())]).chain(stream::pending());
        Box::pin(RecordBatchStreamAdapter::new(self.0.schema(), batches))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_write_stops_the_insert() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_early_failure").await;

    // Repartitioning would hold the small batch back.
    let one_partition = "SET datafusion.execution.target_partitions = 1";
    query(&ctx, one_partition).await.unwrap();
    let row = "SELECT 1 AS id, 'not a partition' AS region, 1.0 AS price, NULL AS created";
    let input = IdleInput(query(&ctx, row).await.unwrap().remove(0));
    let input = StreamingTable::try_new(input.0.schema(), vec![Arc::new(input)]).unwrap();
    ctx.register_table("idle", Arc::new(input)).unwrap();

    let insert = "INSERT INTO fluss.fluss.test_df_early_failure SELECT * FROM idle";
    let error = timeout(Duration::from_secs(30), query(&ctx, insert)).await;
    let error = error.expect("insert waits for the input").unwrap_err();
    assert!(error.to_string().contains("not a partition"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_insert_does_not_flush_other_tables() {
    let cluster = support::get_shared_cluster();
    let config = Config {
        bootstrap_servers: cluster.plaintext_bootstrap_servers().to_string(),
        writer_batch_timeout_ms: 3_600_000,
        ..Default::default()
    };
    let connection = Arc::new(cluster.connect_with_retry(config).await);
    let ctx = SessionContext::new();
    register_fluss(&ctx, "fluss", connection.clone())
        .await
        .unwrap();
    create_log_table(&connection, "test_df_buffered").await;
    create_log_table(&connection, "test_df_no_flush").await;

    let table_path = TablePath::new("fluss", "test_df_buffered");
    let table = connection.get_table(&table_path).await.unwrap();
    let writer = table.new_append().unwrap().create_writer().unwrap();
    let mut row = GenericRow::new(4);
    row.set_field(0, 1);
    row.set_field(1, "eu");
    let buffered = writer.append(&row).unwrap();

    let insert = "INSERT INTO fluss.fluss.test_df_no_flush VALUES (1, 'eu', 1.0, NULL)";
    // The insert may wait for the batch timeout as well.
    let _ = timeout(Duration::from_secs(2), query(&ctx, insert)).await;
    assert!(buffered.now_or_never().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn planned_statements_notice_a_recreated_table() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_recreated").await;
    let insert = "INSERT INTO fluss.fluss.test_df_recreated VALUES (1, 'eu', 1.0, NULL)";
    let planned = ctx.sql(insert).await.unwrap();
    let planned = planned.create_physical_plan().await.unwrap();
    let create_view = "CREATE OR REPLACE VIEW recreated AS
                       SELECT id FROM fluss.fluss.test_df_recreated";
    query(&ctx, create_view).await.unwrap();

    let admin = connection.get_admin().unwrap();
    let table_path = TablePath::new("fluss", "test_df_recreated");
    admin.drop_table(&table_path, false).await.unwrap();
    create_log_table(&connection, "test_df_recreated").await;

    let error = collect(planned, ctx.task_ctx()).await.unwrap_err();
    assert!(error.to_string().contains("was recreated"), "{error}");
    let error = query(&ctx, "SELECT * FROM recreated").await.unwrap_err();
    assert!(error.to_string().contains("was recreated"), "{error}");

    query(&ctx, insert).await.unwrap();
    query(&ctx, create_view).await.unwrap();
    assert_batches_eq!(
        ["+----+", "| id |", "+----+", "| 1  |", "+----+"],
        &query(&ctx, "SELECT * FROM recreated").await.unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn new_tables_can_be_queried_before_a_refresh() {
    let (ctx, connection, catalog) = session().await;
    create_log_table(&connection, "test_df_new_table").await;

    let sql = "SELECT * FROM fluss.fluss.test_df_new_table";
    assert!(query(&ctx, sql).await.unwrap().is_empty());
    let missing = query(&ctx, "SELECT * FROM fluss.fluss.test_df_missing").await;
    assert!(missing.unwrap_err().to_string().contains("not found"));

    let listed = async || {
        let tables = query(&ctx, "SHOW TABLES").await.unwrap();
        let tables = pretty_format_batches(&tables).unwrap().to_string();
        tables.contains("test_df_new_table")
    };
    assert!(!listed().await);
    catalog.refresh().await.unwrap();
    assert!(listed().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_tables_are_refused() {
    let (ctx, connection, _) = session().await;
    let pk_schema = orders_schema().primary_key(vec!["id"]).unwrap();
    let descriptor = TableDescriptor::builder()
        .schema(pk_schema.build().unwrap())
        .build()
        .unwrap();
    create_table(&connection, "test_df_pk", descriptor).await;

    for sql in [
        "SELECT * FROM fluss.fluss.test_df_pk",
        "INSERT INTO fluss.fluss.test_df_pk VALUES (1, 'eu', 1.0, NULL)",
    ] {
        let error = query(&ctx, sql).await.unwrap_err().to_string();
        assert!(error.contains("not implemented"), "{sql}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_enabled_tables_only_accept_inserts() {
    let (ctx, connection, _) = session().await;
    create_log_table(&connection, "test_df_lake").await;
    let create_view = "CREATE VIEW older AS SELECT id FROM fluss.fluss.test_df_lake";
    query(&ctx, create_view).await.unwrap();

    let enabled = Some("true".to_string());
    let changes = AlterTableChanges {
        config_changes: vec![AlterConfig::new(
            "table.datalake.enabled",
            enabled,
            AlterConfigOpType::Set,
        )],
        ..Default::default()
    };
    let table_path = TablePath::new("fluss", "test_df_lake");
    let admin = connection.get_admin().unwrap();
    admin
        .alter_table(&table_path, false, changes)
        .await
        .unwrap();

    insert_orders(&ctx, "test_df_lake").await;
    for table in ["fluss.fluss.test_df_lake", "older"] {
        let error = query(&ctx, &format!("SELECT * FROM {table}")).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("not implemented"), "{table}: {error}");
    }
}
