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

package org.apache.fluss.flink.utils;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.flink.catalog.TestSchemaResolver;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema.SequenceGroup;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogMaterializedTable;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.IntervalFreshness;
import org.apache.flink.table.catalog.ResolvedCatalogMaterializedTable;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.catalog.WatermarkSpec;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.utils.ResolvedExpressionMock;
import org.apache.flink.table.refresh.RefreshHandler;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.apache.flink.table.api.DataTypes.INT;
import static org.apache.flink.table.api.DataTypes.VARBINARY;
import static org.apache.flink.table.api.DataTypes.VARCHAR;
import static org.apache.fluss.flink.FlinkConnectorOptions.BUCKET_KEY;
import static org.apache.fluss.flink.FlinkConnectorOptions.BUCKET_NUMBER;
import static org.apache.fluss.flink.FlinkConnectorOptions.MATERIALIZED_TABLE_DEFINITION_QUERY;
import static org.apache.fluss.flink.FlinkConnectorOptions.MATERIALIZED_TABLE_EXPANDED_QUERY;
import static org.apache.fluss.flink.FlinkConnectorOptions.MATERIALIZED_TABLE_INTERVAL_FRESHNESS;
import static org.apache.fluss.flink.FlinkConnectorOptions.MATERIALIZED_TABLE_INTERVAL_FRESHNESS_TIME_UNIT;
import static org.apache.fluss.flink.FlinkConnectorOptions.MATERIALIZED_TABLE_LOGICAL_REFRESH_MODE;
import static org.apache.fluss.flink.FlinkConnectorOptions.MATERIALIZED_TABLE_ORIGINAL_QUERY;
import static org.apache.fluss.flink.FlinkConnectorOptions.MATERIALIZED_TABLE_REFRESH_MODE;
import static org.apache.fluss.flink.FlinkConnectorOptions.MATERIALIZED_TABLE_REFRESH_STATUS;
import static org.apache.fluss.flink.utils.CatalogTableTestUtils.addOptions;
import static org.apache.fluss.flink.utils.CatalogTableTestUtils.checkEqualsIgnoreSchema;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.types.DataTypes.FIELD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link FlinkConversions}. */
public class FlinkConversionsTest {

    @Test
    void testDedupKeyConversion() {
        Map<String, String> options = new HashMap<>();
        options.put(ConfigOptions.TABLE_DEDUP_KEYS.key(), "id");
        options.put(ConfigOptions.TABLE_DEDUP_TTL.key(), "24 h");
        org.apache.flink.table.types.DataType idType =
                org.apache.flink.table.api.DataTypes.BIGINT().notNull();
        ResolvedSchema schema = ResolvedSchema.of(Column.physical("id", idType));
        CatalogTable catalog =
                CatalogTable.of(
                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                        null,
                        Collections.emptyList(),
                        options);
        TableDescriptor descriptor =
                FlinkConversions.toFlussTable(new ResolvedCatalogTable(catalog, schema));
        assertThat(descriptor.hasPrimaryKey()).isFalse();
        assertThat(descriptor.getDedupKeys()).containsExactly("id");
        assertThat(descriptor.getBucketKeys()).containsExactly("id");
        assertThat(descriptor.getProperties()).containsAllEntriesOf(options);
        assertThat(descriptor.getCustomProperties())
                .doesNotContainKeys(
                        ConfigOptions.TABLE_DEDUP_KEYS.key(), ConfigOptions.TABLE_DEDUP_TTL.key());
        assertThat(descriptor.getSchema().getColumn("id").getDataType().isNullable()).isFalse();
        CatalogTable restored =
                (CatalogTable)
                        FlinkConversions.toFlinkTable(
                                TableInfo.of(
                                        TablePath.of("db", "events"),
                                        1L,
                                        1,
                                        descriptor.withBucketCount(4),
                                        DEFAULT_REMOTE_DATA_DIR,
                                        0L,
                                        0L));
        assertThat(restored.getOptions()).containsAllEntriesOf(options);
        assertThat(new TestSchemaResolver().resolve(restored.getUnresolvedSchema()).getPrimaryKey())
                .isEmpty();
        ResolvedSchema nullable = ResolvedSchema.of(Column.physical("id", idType.nullable()));
        assertThatThrownBy(
                        () ->
                                FlinkConversions.toFlussTable(
                                        new ResolvedCatalogTable(catalog, nullable)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Deduplication key column 'id' must be NOT NULL.");
        ResolvedSchema computed =
                ResolvedSchema.of(
                        Column.physical("source_id", idType),
                        Column.computed(
                                "id", new ResolvedExpressionMock(idType, () -> "source_id")));
        assertThatThrownBy(
                        () ->
                                FlinkConversions.toFlussTable(
                                        new ResolvedCatalogTable(catalog, computed)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Deduplication key column 'id' does not exist in the schema.");
    }

    @Test
    void testConvertBucketCountChange() {
        assertThat(
                        FlinkConversions.toFlussTableChanges(
                                org.apache.flink.table.catalog.TableChange.set(
                                        BUCKET_NUMBER.key(), "8")))
                .containsExactly(TableChange.modifyBucketCount(8));
        assertThat(
                        FlinkConversions.toFlussTableChanges(
                                org.apache.flink.table.catalog.TableChange.set("key", "value")))
                .containsExactly(TableChange.set("key", "value"));
        assertThatThrownBy(
                        () ->
                                FlinkConversions.toFlussTableChanges(
                                        org.apache.flink.table.catalog.TableChange.set(
                                                BUCKET_NUMBER.key(), "0")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Bucket count must be positive");
    }

    @Test
    void testTypeConversion() {
        // create a list with all fluss data types
        List<DataType> flussTypes =
                Arrays.asList(
                        DataTypes.BOOLEAN().copy(false),
                        DataTypes.TINYINT().copy(false),
                        DataTypes.SMALLINT(),
                        DataTypes.INT(),
                        DataTypes.BIGINT(),
                        DataTypes.FLOAT(),
                        DataTypes.DOUBLE(),
                        DataTypes.CHAR(1),
                        DataTypes.STRING(),
                        DataTypes.DECIMAL(10, 2),
                        DataTypes.BINARY(10),
                        DataTypes.BYTES(),
                        DataTypes.DATE(),
                        DataTypes.TIME(),
                        DataTypes.TIMESTAMP(),
                        DataTypes.TIMESTAMP_LTZ(),
                        DataTypes.ARRAY(DataTypes.STRING()),
                        DataTypes.MAP(DataTypes.INT(), DataTypes.STRING()),
                        DataTypes.ROW(
                                FIELD("a", DataTypes.STRING().copy(false)),
                                FIELD("b", DataTypes.INT())));

        // flink types
        List<org.apache.flink.table.types.DataType> flinkTypes =
                Arrays.asList(
                        org.apache.flink.table.api.DataTypes.BOOLEAN().notNull(),
                        org.apache.flink.table.api.DataTypes.TINYINT().notNull(),
                        org.apache.flink.table.api.DataTypes.SMALLINT(),
                        org.apache.flink.table.api.DataTypes.INT(),
                        org.apache.flink.table.api.DataTypes.BIGINT(),
                        org.apache.flink.table.api.DataTypes.FLOAT(),
                        org.apache.flink.table.api.DataTypes.DOUBLE(),
                        org.apache.flink.table.api.DataTypes.CHAR(1),
                        org.apache.flink.table.api.DataTypes.STRING(),
                        org.apache.flink.table.api.DataTypes.DECIMAL(10, 2),
                        org.apache.flink.table.api.DataTypes.BINARY(10),
                        org.apache.flink.table.api.DataTypes.BYTES(),
                        org.apache.flink.table.api.DataTypes.DATE(),
                        org.apache.flink.table.api.DataTypes.TIME(),
                        org.apache.flink.table.api.DataTypes.TIMESTAMP(),
                        org.apache.flink.table.api.DataTypes.TIMESTAMP_LTZ(),
                        org.apache.flink.table.api.DataTypes.ARRAY(
                                org.apache.flink.table.api.DataTypes.STRING()),
                        org.apache.flink.table.api.DataTypes.MAP(
                                org.apache.flink.table.api.DataTypes.INT().notNull(),
                                org.apache.flink.table.api.DataTypes.STRING()),
                        org.apache.flink.table.api.DataTypes.ROW(
                                org.apache.flink.table.api.DataTypes.FIELD(
                                        "a",
                                        org.apache.flink.table.api.DataTypes.STRING().notNull()),
                                org.apache.flink.table.api.DataTypes.FIELD(
                                        "b", org.apache.flink.table.api.DataTypes.INT())));

        // test from fluss types to flink types
        List<org.apache.flink.table.types.DataType> actualFlinkTypes = new ArrayList<>();
        for (DataType flussDataType : flussTypes) {
            actualFlinkTypes.add(FlinkConversions.toFlinkType(flussDataType));
        }
        assertThat(actualFlinkTypes).isEqualTo(flinkTypes);

        // test from flink types to fluss types
        List<DataType> actualFlussTypes = new ArrayList<>();
        for (org.apache.flink.table.types.DataType flinkDataType : flinkTypes) {
            actualFlussTypes.add(FlinkConversions.toFlussType(flinkDataType));
        }
        assertThat(actualFlussTypes).isEqualTo(flussTypes);

        // check the field id of rowType.
        assertThat(
                        DataTypeChecks.equalsWithFieldId(
                                actualFlussTypes.get(actualFlussTypes.size() - 1),
                                flussTypes.get(flinkTypes.size() - 1)))
                .isTrue();

        // test conversion for data types not supported in Fluss
        assertThatThrownBy(() -> FlinkConversions.toFlussType(VARCHAR(10)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Unsupported data type: %s", VARCHAR(10).getLogicalType());

        assertThatThrownBy(() -> FlinkConversions.toFlussType(VARBINARY(10)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Unsupported data type: %s", VARBINARY(10).getLogicalType());
    }

    @Test
    void testTableConversion() {
        // test convert flink table to fluss table
        ResolvedExpression computeColExpr =
                new ResolvedExpressionMock(
                        org.apache.flink.table.api.DataTypes.TIMESTAMP(3), () -> "orig_ts");
        ResolvedExpression watermarkExpr =
                new ResolvedExpressionMock(
                        org.apache.flink.table.api.DataTypes.TIMESTAMP(3), () -> "orig_ts");
        ResolvedSchema schema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical(
                                        "order_id",
                                        org.apache.flink.table.api.DataTypes.STRING().notNull()),
                                Column.physical(
                                        "item",
                                        org.apache.flink.table.api.DataTypes.ROW(
                                                org.apache.flink.table.api.DataTypes.FIELD(
                                                        "item_id",
                                                        org.apache.flink.table.api.DataTypes
                                                                .STRING()),
                                                org.apache.flink.table.api.DataTypes.FIELD(
                                                        "item_price",
                                                        org.apache.flink.table.api.DataTypes
                                                                .STRING()),
                                                org.apache.flink.table.api.DataTypes.FIELD(
                                                        "item_details",
                                                        org.apache.flink.table.api.DataTypes.ROW(
                                                                org.apache.flink.table.api.DataTypes
                                                                        .FIELD(
                                                                                "category",
                                                                                org.apache.flink
                                                                                        .table.api
                                                                                        .DataTypes
                                                                                        .STRING()),
                                                                org.apache.flink.table.api.DataTypes
                                                                        .FIELD(
                                                                                "specifications",
                                                                                org.apache.flink
                                                                                        .table.api
                                                                                        .DataTypes
                                                                                        .STRING()))))),
                                Column.physical(
                                        "orig_ts",
                                        org.apache.flink.table.api.DataTypes.TIMESTAMP()),
                                Column.computed("compute_ts", computeColExpr)),
                        Collections.singletonList(WatermarkSpec.of("orig_ts", watermarkExpr)),
                        UniqueConstraint.primaryKey(
                                "PK_order_id", Collections.singletonList("order_id")));
        Map<String, String> options = new HashMap<>();
        options.put("k1", "v1");
        options.put("k2", "v2");
        CatalogTable flinkTable =
                CatalogTable.of(
                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                        "test comment",
                        Collections.emptyList(),
                        options);

        // check the converted table
        TableDescriptor flussTable =
                FlinkConversions.toFlussTable(new ResolvedCatalogTable(flinkTable, schema));
        String expectFlussTableString =
                "TableDescriptor{schema=Schema{columns=[order_id STRING NOT NULL, item ROW<`item_id` STRING, `item_price` STRING, `item_details` ROW<`category` STRING, `specifications` STRING>>, orig_ts TIMESTAMP(6)], "
                        + "primaryKey=CONSTRAINT PK_order_id PRIMARY KEY (order_id), "
                        + "autoIncrementColumnNames=[], highestFieldId=7}, comment='test comment', partitionKeys=[], "
                        + "tableDistribution={bucketKeys=[order_id] bucketCount=null}, "
                        + "properties={}, "
                        + "customProperties={"
                        + "schema.3.data-type=TIMESTAMP(3), "
                        + "schema.watermark.0.strategy.expr=orig_ts, "
                        + "schema.3.name=compute_ts, "
                        + "schema.watermark.0.rowtime=orig_ts, "
                        + "schema.watermark.0.strategy.data-type=TIMESTAMP(3), "
                        + "k1=v1, k2=v2, "
                        + "schema.3.expr=orig_ts}}";
        assertThat(flussTable.toString()).isEqualTo(expectFlussTableString);
        assertThat(flussTable.getSchema().getColumnIds()).containsExactly(0, 1, 7);
        // check the nested row column "item"
        org.apache.fluss.metadata.Schema.Column column = flussTable.getSchema().getColumns().get(1);
        assertThat(column.getName()).isEqualTo("item");
        assertThat(column.getDataType()).isInstanceOf(RowType.class);
        RowType rowType = (RowType) column.getDataType();
        assertThat(rowType.getFields())
                .containsExactly(
                        FIELD("item_id", DataTypes.STRING(), 2),
                        FIELD("item_price", DataTypes.STRING(), 3),
                        FIELD(
                                "item_details",
                                DataTypes.ROW(
                                        FIELD("category", DataTypes.STRING(), 5),
                                        FIELD("specifications", DataTypes.STRING(), 6)),
                                4));

        // test convert fluss table to flink table
        TablePath tablePath = TablePath.of("db", "table");
        long currentMillis = System.currentTimeMillis();
        TableInfo tableInfo =
                TableInfo.of(
                        tablePath,
                        1L,
                        1,
                        flussTable.withBucketCount(1),
                        DEFAULT_REMOTE_DATA_DIR,
                        currentMillis,
                        currentMillis);
        // get the converted flink table
        CatalogTable convertedFlinkTable = (CatalogTable) FlinkConversions.toFlinkTable(tableInfo);

        // resolve it and check
        TestSchemaResolver resolver = new TestSchemaResolver();
        resolver.addExpression("compute_ts", computeColExpr);
        resolver.addExpression("orig_ts", watermarkExpr);
        // check the resolved schema
        assertThat(resolver.resolve(convertedFlinkTable.getUnresolvedSchema())).isEqualTo(schema);
        // check the converted flink table is equal to the origin flink table
        // need to put bucket key option
        Map<String, String> bucketKeyOption = new HashMap<>();
        bucketKeyOption.put(BUCKET_KEY.key(), "order_id");
        bucketKeyOption.put(BUCKET_NUMBER.key(), "1");
        CatalogTable expectedTable = addOptions(flinkTable, bucketKeyOption);
        checkEqualsIgnoreSchema(convertedFlinkTable, expectedTable);
    }

    @Test
    void testSecondaryIndexConversion() {
        Map<String, String> options = new HashMap<>();
        String key = "secondary-index.idx.columns";
        options.put(key, "region");
        options.put("secondary-index.idx.bucket.num", "8");
        ResolvedSchema schema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical(
                                        "id", org.apache.flink.table.api.DataTypes.INT().notNull()),
                                Column.physical(
                                        "region", org.apache.flink.table.api.DataTypes.STRING())),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey("pk", Collections.singletonList("id")));
        CatalogTable table =
                CatalogTable.of(
                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                        "orders",
                        Collections.emptyList(),
                        options);
        TableDescriptor descriptor =
                FlinkConversions.toFlussTable(new ResolvedCatalogTable(table, schema));
        assertThat(descriptor.getProperties()).doesNotContainKey(key);
        assertThat(descriptor.getCustomProperties()).doesNotContainKey(key);
        assertThat(descriptor.getSchema().getIndexes()).hasSize(1);
        assertThat(table.getOptions()).containsEntry(key, "region");

        TableInfo info =
                TableInfo.of(
                        TablePath.of("db", "orders"),
                        1L,
                        1,
                        descriptor.withBucketCount(1),
                        DEFAULT_REMOTE_DATA_DIR,
                        1L,
                        1L);
        assertThat(FlinkConversions.toFlinkTable(info).getOptions())
                .containsEntry(key, "region")
                .containsEntry("secondary-index.idx.visibility", "sync")
                .containsEntry("secondary-index.idx.bucket.num", "8");
    }

    @Test
    void testTableConversionWithOptions() {
        Map<String, String> options = new HashMap<>();
        // forward table option & enum type
        options.put(ConfigOptions.TABLE_LOG_FORMAT.key(), "indexed");
        options.put(
                ConfigOptions.TABLE_KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA.key(), "16mb");
        // forward client memory option
        options.put(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE.key(), "64mb");
        // forward client duration option
        options.put(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT.key(), "32s");

        ResolvedSchema schema =
                new ResolvedSchema(
                        Collections.singletonList(
                                Column.physical(
                                        "order_id",
                                        org.apache.flink.table.api.DataTypes.STRING().notNull())),
                        Collections.emptyList(),
                        null);
        CatalogTable flinkTable =
                CatalogTable.of(
                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                        "test comment",
                        Collections.emptyList(),
                        options);

        TableDescriptor flussTable =
                FlinkConversions.toFlussTable(new ResolvedCatalogTable(flinkTable, schema));

        assertThat(flussTable.getProperties())
                .containsEntry(ConfigOptions.TABLE_LOG_FORMAT.key(), "indexed")
                .containsEntry(
                        ConfigOptions.TABLE_KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA.key(),
                        "16mb");
        assertThat(flussTable.getCustomProperties())
                .containsEntry(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE.key(), "64mb")
                .containsEntry(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT.key(), "32s");
    }

    @Test
    void testTableConversionForCustomProperties() {
        Map<String, String> options = new HashMap<>();
        // forward table option & enum type
        options.put(ConfigOptions.TABLE_LOG_FORMAT.key(), "indexed");
        // forward client memory option
        options.put(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE.key(), "64mb");
        // forward client duration option
        options.put(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT.key(), "32s");

        ResolvedSchema schema =
                new ResolvedSchema(
                        Collections.singletonList(
                                Column.physical(
                                        "order_id",
                                        org.apache.flink.table.api.DataTypes.STRING().notNull())),
                        Collections.emptyList(),
                        null);
        CatalogTable flinkTable =
                CatalogTable.of(
                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                        "test comment",
                        Collections.emptyList(),
                        options);

        TableDescriptor flussTable =
                FlinkConversions.toFlussTable(new ResolvedCatalogTable(flinkTable, schema));

        assertThat(flussTable.getProperties())
                .containsEntry(ConfigOptions.TABLE_LOG_FORMAT.key(), "indexed");

        HashMap<String, String> customProperties = new HashMap<>();
        customProperties.put(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE.key(), "64mb");
        customProperties.put(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT.key(), "32s");
        assertThat(flussTable.getCustomProperties()).containsExactlyEntriesOf(customProperties);
    }

    private static TableDescriptor toFlussTableWithOptions(Map<String, String> options) {
        ResolvedSchema schema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("k", INT().notNull()),
                                Column.physical("a", INT()),
                                Column.physical("b", INT()),
                                Column.physical("c", INT()),
                                Column.physical("g1", INT()),
                                Column.physical("g2", INT()),
                                Column.physical("g3", INT())),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey("PK_k", Collections.singletonList("k")));
        return toFlussTableWithOptions(schema, options);
    }

    @Test
    void testSequenceGroupsRoundTrip() {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("sequence-group.ship.sequence-by", "g1");
        options.put("sequence-group.ship.columns", "c");
        options.put("sequence-group.ship.remove-record-on-delete", "FALSE");
        options.put("sequence-group.pay.sequence-by", " g3 , g2 ");
        options.put("sequence-group.pay.columns", " b , a ");
        options.put("sequence-group.pay.remove-record-on-delete", "TrUe");
        TableDescriptor table = toFlussTableWithOptions(options);
        List<SequenceGroup> groups = table.getSchema().getSequenceGroups();
        assertThat(FlinkConversions.parseSequenceGroups(Collections.emptyMap())).isEmpty();
        assertThat(FlinkConversions.parseSequenceGroups(options)).containsExactlyElementsOf(groups);
        assertThat(groups)
                .containsExactly(
                        SequenceGroup.builder("pay")
                                .sequenceBy("g3", "g2")
                                .columns("b", "a")
                                .removeRecordOnDelete(true)
                                .build(),
                        SequenceGroup.builder("ship").sequenceBy("g1").columns("c").build());
        assertThat(table.getCustomProperties()).isEmpty();

        Map<String, String> normalized = toFlinkOptions(table);
        assertThat(normalized)
                .containsEntry("sequence-group.ship.sequence-by", "g1")
                .containsEntry("sequence-group.ship.columns", "c")
                .doesNotContainKey("sequence-group.ship.remove-record-on-delete")
                .containsEntry("sequence-group.pay.sequence-by", "g3,g2")
                .containsEntry("sequence-group.pay.columns", "b,a")
                .containsEntry("sequence-group.pay.remove-record-on-delete", "true");
        assertThat(toFlussTableWithOptions(normalized).getSchema().getSequenceGroups())
                .isEqualTo(groups);
    }

    @Test
    void testInvalidSequenceGroupOptions() {
        for (String key :
                Arrays.asList(
                        "sequence-group.pay",
                        "sequence-group..columns",
                        "sequence-group.pay.",
                        "sequence-group.pay.update-on-equal",
                        "sequence-group.pay.columns.extra")) {
            assertRejected(Collections.singletonMap(key, "a"), key);
        }
        Map<String, String> invalidName = new HashMap<>();
        invalidName.put("sequence-group.pay-1.sequence-by", "g1");
        invalidName.put("sequence-group.pay-1.columns", "a");
        assertRejected(invalidName, "Invalid sequence group name");

        String sequence = "sequence-group.pay.sequence-by";
        String columns = "sequence-group.pay.columns";
        assertRejected(
                Collections.singletonMap("sequence-group.pay.remove-record-on-delete", "true"),
                sequence);
        assertRejected(Collections.singletonMap(sequence, "g1"), columns);
        assertRejected(Collections.singletonMap(columns, "a"), sequence);
        Map<String, String> options = new HashMap<>();
        options.put(sequence, "g1");
        options.put(columns, "a");
        for (String key : Arrays.asList(sequence, columns)) {
            String original = options.get(key);
            for (String value : Arrays.asList(null, "", "a, ,b", "g1,")) {
                options.put(key, value);
                assertThatThrownBy(() -> FlinkConversions.parseSequenceGroups(options))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(key);
            }
            options.put(key, original);
        }
        options.put("sequence-group.pay.remove-record-on-delete", "yes");
        assertRejected(options, "expected true or false");
    }

    private static void assertRejected(Map<String, String> options, String message) {
        assertThatThrownBy(() -> toFlussTableWithOptions(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message);
    }

    @Test
    void testLegacyCustomPropertyDoesNotDeclareSequenceGroup() {
        TableDescriptor descriptor =
                TableDescriptor.builder(toFlussTableWithOptions(Collections.emptyMap()))
                        .customProperty("fields.g1.sequence-group", "a")
                        .customProperty("sequence-group.pay.sequence-by", "g1")
                        .customProperty("sequence-group.pay.columns", "a")
                        .build();
        Map<String, String> options = toFlinkOptions(descriptor);
        assertThat(options)
                .containsEntry("fields.g1.sequence-group", "a")
                .doesNotContainKeys("sequence-group.pay.sequence-by", "sequence-group.pay.columns");
        assertThat(FlinkConversions.parseSequenceGroups(options)).isEmpty();
    }

    @Test
    void testSequenceGroupWithAmbiguousColumnName() {
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                org.apache.fluss.metadata.Schema.newBuilder()
                                        .column("k", DataTypes.INT())
                                        .column("g", DataTypes.INT())
                                        .column("a,b", DataTypes.INT())
                                        .primaryKey("k")
                                        .sequenceGroup(
                                                SequenceGroup.builder("pay")
                                                        .sequenceBy("g")
                                                        .columns("a,b")
                                                        .build())
                                        .build())
                        .distributedBy(1, "k")
                        .build();
        assertThatThrownBy(() -> toFlinkOptions(descriptor))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("a,b");
    }

    private static Map<String, String> toFlinkOptions(TableDescriptor flussTable) {
        TableInfo tableInfo =
                TableInfo.of(
                        TablePath.of("db", "t"),
                        1L,
                        1,
                        flussTable.withBucketCount(1),
                        DEFAULT_REMOTE_DATA_DIR,
                        0L,
                        0L);
        return FlinkConversions.toFlinkTable(tableInfo).getOptions();
    }

    @Test
    void testKvValueLayoutVersionIsExposed() {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_FORMAT.key(), "compacted");
        properties.put(
                ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                String.valueOf(KvValueLayout.TAGGED.version()));

        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(
                                org.apache.fluss.metadata.Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .primaryKey("id")
                                        .build())
                        .distributedBy(1, "id")
                        .properties(properties)
                        .customProperty("client.custom-option", "custom-value")
                        .build();
        long currentMillis = System.currentTimeMillis();
        TableInfo tableInfo =
                TableInfo.of(
                        TablePath.of("db", "table"),
                        1L,
                        1,
                        descriptor,
                        DEFAULT_REMOTE_DATA_DIR,
                        currentMillis,
                        currentMillis);

        CatalogTable flinkTable = (CatalogTable) FlinkConversions.toFlinkTable(tableInfo);

        assertThat(flinkTable.getOptions())
                .containsEntry(ConfigOptions.TABLE_KV_FORMAT.key(), "compacted")
                .containsEntry("client.custom-option", "custom-value")
                .containsEntry(
                        ConfigOptions.TABLE_KV_VALUE_LAYOUT_VERSION.key(),
                        String.valueOf(KvValueLayout.TAGGED.version()));
    }

    @Test
    void testOptionConversions() {
        ConfigOption<?> flinkOption = FlinkConversions.toFlinkOption(ConfigOptions.TABLE_KV_FORMAT);
        assertThat(flinkOption)
                .isEqualTo(
                        org.apache.flink.configuration.ConfigOptions.key(
                                        ConfigOptions.TABLE_KV_FORMAT.key())
                                .enumType(KvFormat.class)
                                .defaultValue(KvFormat.COMPACTED)
                                .withDescription(ConfigOptions.TABLE_KV_FORMAT.description()));

        flinkOption = FlinkConversions.toFlinkOption(ConfigOptions.CLIENT_REQUEST_TIMEOUT);
        assertThat(flinkOption)
                .isEqualTo(
                        org.apache.flink.configuration.ConfigOptions.key(
                                        ConfigOptions.CLIENT_REQUEST_TIMEOUT.key())
                                .stringType()
                                .defaultValue("30 s")
                                .withDescription(
                                        ConfigOptions.CLIENT_REQUEST_TIMEOUT.description()));

        flinkOption = FlinkConversions.toFlinkOption(ConfigOptions.TABLE_LOG_LOCAL_TTL);
        assertThat(flinkOption)
                .isEqualTo(
                        org.apache.flink.configuration.ConfigOptions.key(
                                        ConfigOptions.TABLE_LOG_LOCAL_TTL.key())
                                .stringType()
                                .noDefaultValue()
                                .withDescription(ConfigOptions.TABLE_LOG_LOCAL_TTL.description()));

        assertThat(
                        FlinkConversions.toFlinkOption(
                                        ConfigOptions
                                                .TABLE_KV_ROCKSDB_MANAGED_MEMORY_MAX_BUDGET_PER_REPLICA)
                                .hasDefaultValue())
                .isFalse();

        flinkOption =
                FlinkConversions.toFlinkOption(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE);
        assertThat(flinkOption)
                .isEqualTo(
                        org.apache.flink.configuration.ConfigOptions.key(
                                        ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE.key())
                                .stringType()
                                .defaultValue("64 mb")
                                .withDescription(
                                        ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE
                                                .description()));

        flinkOption = FlinkConversions.toFlinkOption(ConfigOptions.TABLE_KV_TTL);
        assertThat(flinkOption)
                .isEqualTo(
                        org.apache.flink.configuration.ConfigOptions.key(
                                        ConfigOptions.TABLE_KV_TTL.key())
                                .stringType()
                                .noDefaultValue()
                                .withDescription(ConfigOptions.TABLE_KV_TTL.description()));
    }

    @Test
    void testFlinkMaterializedTableConversions() {
        ResolvedSchema schema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical(
                                        "order_id",
                                        org.apache.flink.table.api.DataTypes.STRING().notNull()),
                                Column.physical(
                                        "orig_ts",
                                        org.apache.flink.table.api.DataTypes.TIMESTAMP())),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey(
                                "PK_order_id", Collections.singletonList("order_id")));
        Map<String, String> options = new HashMap<>();
        options.put("k1", "v1");
        options.put("k2", "v2");

        TestRefreshHandler refreshHandler = new TestRefreshHandler("jobID: xxx, clusterId: yyy");
        CatalogMaterializedTable flinkMaterializedTable =
                CatalogMaterializedTable.newBuilder()
                        .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
                        .comment("test comment")
                        .options(options)
                        .definitionQuery("select order_id, orig_ts from t")
                        .freshness(IntervalFreshness.of("5", IntervalFreshness.TimeUnit.SECOND))
                        .logicalRefreshMode(CatalogMaterializedTable.LogicalRefreshMode.CONTINUOUS)
                        .refreshMode(CatalogMaterializedTable.RefreshMode.CONTINUOUS)
                        .refreshStatus(CatalogMaterializedTable.RefreshStatus.INITIALIZING)
                        .refreshHandlerDescription(refreshHandler.asSummaryString())
                        .serializedRefreshHandler(refreshHandler.toBytes())
                        .build();

        // check the converted table
        TableDescriptor flussTable =
                FlinkConversions.toFlussTable(
                        new ResolvedCatalogMaterializedTable(flinkMaterializedTable, schema));
        String expectFlussTableString =
                "TableDescriptor{schema=Schema{columns=[order_id STRING NOT NULL, orig_ts TIMESTAMP(6)], "
                        + "primaryKey=CONSTRAINT PK_order_id PRIMARY KEY (order_id), "
                        + "autoIncrementColumnNames=[], highestFieldId=1}, comment='test comment', partitionKeys=[], "
                        + "tableDistribution={bucketKeys=[order_id] bucketCount=null}, "
                        + "properties={}, "
                        + "customProperties={materialized-table.definition-query=select order_id, orig_ts from t, "
                        + "materialized-table.logical-refresh-mode=CONTINUOUS, "
                        + "materialized-table.refresh-status=INITIALIZING, "
                        + "k1=v1, k2=v2, "
                        + "materialized-table.interval-freshness=5, "
                        + "materialized-table.refresh-handler-description=test refresh handler, "
                        + "materialized-table.refresh-handler-bytes=am9iSUQ6IHh4eCwgY2x1c3RlcklkOiB5eXk=, "
                        + "materialized-table.interval-freshness.time-unit=SECOND, "
                        + "materialized-table.refresh-mode=CONTINUOUS}}";
        assertThat(flussTable.toString()).isEqualTo(expectFlussTableString);

        // test convert fluss table to flink table
        TablePath tablePath = TablePath.of("db", "table");
        long currentMillis = System.currentTimeMillis();
        TableInfo tableInfo =
                TableInfo.of(
                        tablePath,
                        1L,
                        1,
                        flussTable.withBucketCount(1),
                        DEFAULT_REMOTE_DATA_DIR,
                        currentMillis,
                        currentMillis);
        // get the converted flink table
        CatalogMaterializedTable convertedFlinkMaterializedTable =
                (CatalogMaterializedTable) FlinkConversions.toFlinkTable(tableInfo);

        // resolve it and check
        TestSchemaResolver resolver = new TestSchemaResolver();
        // check the resolved schema
        assertThat(resolver.resolve(convertedFlinkMaterializedTable.getUnresolvedSchema()))
                .isEqualTo(schema);
        // check the converted flink table is equal to the origin flink table
        // need to put bucket key option
        Map<String, String> bucketKeyOption = new HashMap<>();
        bucketKeyOption.put(BUCKET_KEY.key(), "order_id");
        bucketKeyOption.put(BUCKET_NUMBER.key(), "1");
        CatalogMaterializedTable expectedTable =
                addOptions(flinkMaterializedTable, bucketKeyOption);
        checkEqualsIgnoreSchema(convertedFlinkMaterializedTable, expectedTable);
    }

    @Test
    void testAggregationFunctionRoundTrip() {
        // Test Flink → Fluss → Flink conversion preserves aggregation functions.
        ResolvedSchema schema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical(
                                        "id", org.apache.flink.table.api.DataTypes.INT().notNull()),
                                Column.physical(
                                        "sum_val", org.apache.flink.table.api.DataTypes.INT()),
                                Column.physical(
                                        "tags", org.apache.flink.table.api.DataTypes.STRING())),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey("PK_id", Collections.singletonList("id")));

        Map<String, String> options = new HashMap<>();
        options.put("table.merge-engine", "aggregation");
        options.put("fields.sum_val.agg", "sum");
        options.put("fields.sum_val.ignore-retract", "true");
        options.put("fields.tags.agg", "listagg");
        options.put("fields.tags.listagg.delimiter", "|");

        CatalogTable flinkTable =
                CatalogTable.of(
                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                        "round trip test",
                        Collections.emptyList(),
                        options);

        // Flink → Fluss
        TableDescriptor flussTable =
                FlinkConversions.toFlussTable(new ResolvedCatalogTable(flinkTable, schema));
        assertThat(flussTable.getSchema().getAggFunction("sum_val").get().isIgnoreRetract())
                .isTrue();
        assertThat(flussTable.getCustomProperties())
                .doesNotContainKey("fields.sum_val.ignore-retract");

        // Fluss → Flink
        TablePath tablePath = TablePath.of("db", "table");
        long currentMillis = System.currentTimeMillis();
        TableInfo tableInfo =
                TableInfo.of(
                        tablePath,
                        1L,
                        1,
                        flussTable.withBucketCount(1),
                        DEFAULT_REMOTE_DATA_DIR,
                        currentMillis,
                        currentMillis);
        CatalogTable convertedFlinkTable = (CatalogTable) FlinkConversions.toFlinkTable(tableInfo);

        // Verify aggregation functions are preserved
        assertThat(convertedFlinkTable.getOptions()).containsAllEntriesOf(options);
    }

    @Test
    void testIgnoreRetractRequiresKnownAggregationColumn() {
        ResolvedSchema schema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("id", org.apache.flink.table.api.DataTypes.INT()),
                                Column.physical(
                                        "total", org.apache.flink.table.api.DataTypes.INT())),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey("PK_id", Collections.singletonList("id")));
        Map<String, String> options = new HashMap<>();
        options.put("table.merge-engine", "aggregation");
        options.put("fields.missing.ignore-retract", "true");
        assertThatThrownBy(() -> toFlussTableWithOptions(schema, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fields.missing.ignore-retract");

        options.remove("fields.missing.ignore-retract");
        options.put("fields.total.ignore-retract", "true");
        options.remove("table.merge-engine");
        assertThatThrownBy(() -> toFlussTableWithOptions(schema, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fields.total.ignore-retract");

        options.put("table.merge-engine", "aggregation");
        options.remove("fields.total.ignore-retract");
        options.put("fields.id.ignore-retract", "true");
        assertThatThrownBy(() -> toFlussTableWithOptions(schema, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("primary key column 'id'");

        options.remove("fields.id.ignore-retract");
        options.put("fields.total.agg", "sum");
        options.put("fields.total.sum.ignore-retract", "true");
        assertThatThrownBy(() -> toFlussTableWithOptions(schema, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Use 'fields.total.ignore-retract'");
    }

    private static TableDescriptor toFlussTableWithOptions(
            ResolvedSchema schema, Map<String, String> options) {
        CatalogTable table =
                CatalogTable.of(
                        Schema.newBuilder().fromResolvedSchema(schema).build(),
                        null,
                        Collections.emptyList(),
                        options);
        return FlinkConversions.toFlussTable(new ResolvedCatalogTable(table, schema));
    }

    /**
     * Verifies that {@link FlinkConversions#toFlinkTable} can read a materialized-table payload
     * that only carries {@code definition-query} — the shape persisted by Fluss before Flink 2.3
     * introduced {@code original-query}/{@code expanded-query}. The deserialization must not fail,
     * the definition-query must survive, and the three query keys must be consumed from the
     * resulting options map.
     *
     * <p>The {@code fluss-flink-common} test classpath uses the Flink 1.20/2.2 adapter, where the
     * {@code originalQuery}/{@code expandedQuery} setters are no-ops, so this test only asserts the
     * public surface: definition-query is preserved, and the three query keys are not leaked into
     * {@code getOptions()}. Verifying that the Flink 2.3 adapter actually populates the new fields
     * with the fallback value is covered by the dedicated test in {@code Flink23CatalogTest}.
     */
    @Test
    void testMaterializedTableFallsBackToDefinitionQueryForLegacyData() {
        String definitionQuery = "SELECT order_id FROM t";

        Map<String, String> customProperties = new HashMap<>();
        customProperties.put(MATERIALIZED_TABLE_DEFINITION_QUERY.key(), definitionQuery);
        customProperties.put(MATERIALIZED_TABLE_INTERVAL_FRESHNESS.key(), "5");
        customProperties.put(
                MATERIALIZED_TABLE_INTERVAL_FRESHNESS_TIME_UNIT.key(),
                IntervalFreshness.TimeUnit.SECOND.name());
        customProperties.put(
                MATERIALIZED_TABLE_LOGICAL_REFRESH_MODE.key(),
                CatalogMaterializedTable.LogicalRefreshMode.CONTINUOUS.name());
        customProperties.put(
                MATERIALIZED_TABLE_REFRESH_MODE.key(),
                CatalogMaterializedTable.RefreshMode.CONTINUOUS.name());
        customProperties.put(
                MATERIALIZED_TABLE_REFRESH_STATUS.key(),
                CatalogMaterializedTable.RefreshStatus.INITIALIZING.name());
        // Intentionally NO materialized-table.original-query / expanded-query entries —
        // simulates a legacy persisted payload from before Flink 2.3.

        org.apache.fluss.metadata.Schema flussSchema =
                org.apache.fluss.metadata.Schema.newBuilder()
                        .column("order_id", org.apache.fluss.types.DataTypes.STRING())
                        .build();
        TableDescriptor flussDescriptor =
                TableDescriptor.builder()
                        .schema(flussSchema)
                        .distributedBy(1, Collections.singletonList("order_id"))
                        .customProperties(customProperties)
                        .build();

        TablePath tablePath = TablePath.of("db", "table");
        long currentMillis = System.currentTimeMillis();
        TableInfo tableInfo =
                TableInfo.of(
                        tablePath,
                        1L,
                        1,
                        flussDescriptor,
                        DEFAULT_REMOTE_DATA_DIR,
                        currentMillis,
                        currentMillis);

        CatalogMaterializedTable flinkTable =
                (CatalogMaterializedTable) FlinkConversions.toFlinkTable(tableInfo);

        // Legacy payload: deserialization must succeed and definition-query must round-trip.
        assertThat(flinkTable.getDefinitionQuery()).isEqualTo(definitionQuery);
        // All three materialized-table query keys are consumed by the prefix-strip step,
        // so they must not leak into getOptions().
        assertThat(flinkTable.getOptions())
                .doesNotContainKey(MATERIALIZED_TABLE_DEFINITION_QUERY.key())
                .doesNotContainKey(MATERIALIZED_TABLE_ORIGINAL_QUERY.key())
                .doesNotContainKey(MATERIALIZED_TABLE_EXPANDED_QUERY.key());
    }

    /**
     * Verifies that {@link FlinkConversions#toFlussTable} writes the definition-query key (along
     * with the rest of the materialized-table configuration) into {@code
     * TableDescriptor.getCustomProperties()}, while keeping original/expanded-query out of the map
     * when the active adapter does not expose them. Under the {@code fluss-flink-common} test
     * classpath {@code CatalogMaterializedTableAdapter#getOriginalQuery} and {@code
     * getExpandedQuery} return {@code null} for Flink 1.20/2.2, so those keys must be omitted
     * entirely (a null value would otherwise break downstream readers that route customProperties
     * through {@code Configuration.setString}). On Flink 2.3+ both keys would appear with their
     * real values — that branch is covered by the dedicated test in the Flink 2.3 module.
     */
    @Test
    void testMaterializedTableSerializesSeparateQueriesIntoCustomProperties() {
        String definitionQuery = "SELECT order_id, orig_ts FROM t";

        ResolvedSchema resolvedSchema =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical(
                                        "order_id",
                                        org.apache.flink.table.api.DataTypes.STRING().notNull()),
                                Column.physical(
                                        "orig_ts",
                                        org.apache.flink.table.api.DataTypes.TIMESTAMP())),
                        Collections.emptyList(),
                        UniqueConstraint.primaryKey(
                                "PK_order_id", Collections.singletonList("order_id")));
        Map<String, String> flinkOptions = new HashMap<>();
        flinkOptions.put("k1", "v1");

        CatalogMaterializedTable flinkMaterializedTable =
                CatalogMaterializedTable.newBuilder()
                        .schema(Schema.newBuilder().fromResolvedSchema(resolvedSchema).build())
                        .comment("test comment")
                        .options(flinkOptions)
                        .definitionQuery(definitionQuery)
                        .freshness(IntervalFreshness.of("5", IntervalFreshness.TimeUnit.SECOND))
                        .logicalRefreshMode(CatalogMaterializedTable.LogicalRefreshMode.CONTINUOUS)
                        .refreshMode(CatalogMaterializedTable.RefreshMode.CONTINUOUS)
                        .refreshStatus(CatalogMaterializedTable.RefreshStatus.INITIALIZING)
                        .build();

        TableDescriptor flussTable =
                FlinkConversions.toFlussTable(
                        new ResolvedCatalogMaterializedTable(
                                flinkMaterializedTable, resolvedSchema));

        Map<String, String> customProperties = flussTable.getCustomProperties();

        // definitionQuery is supported by every Flink version and is always persisted verbatim.
        assertThat(customProperties)
                .containsEntry(MATERIALIZED_TABLE_DEFINITION_QUERY.key(), definitionQuery);
        // On Flink 1.20/2.2 the adapter returns null for original/expanded; the serialization
        // must omit them entirely instead of writing a null entry, otherwise downstream readers
        // (e.g. Configuration.setString) blow up with a NullPointerException.
        assertThat(customProperties)
                .doesNotContainKey(MATERIALIZED_TABLE_ORIGINAL_QUERY.key())
                .doesNotContainKey(MATERIALIZED_TABLE_EXPANDED_QUERY.key());
    }

    /** Test refresh handler for testing purpose. */
    public static class TestRefreshHandler implements RefreshHandler {

        private final String handlerString;

        public TestRefreshHandler(String handlerString) {
            this.handlerString = handlerString;
        }

        @Override
        public String asSummaryString() {
            return "test refresh handler";
        }

        public byte[] toBytes() {
            return handlerString.getBytes();
        }
    }
}
