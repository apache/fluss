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

package org.apache.fluss.lake.paimon.flink;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.core.execution.JobClient;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.CollectionUtil;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;

import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests LIMIT on Flink batch queries that combine Fluss and Paimon data. */
class FlinkUnionReadLimitITCase extends FlinkUnionReadTestBase {

    private final TestTableNames tableNames = new TestTableNames();

    @ParameterizedTest(name = "primaryKey={0}")
    @ValueSource(booleans = {false, true})
    void testLimitIncludesLakeOnlyPartition(boolean primaryKey) throws Exception {
        TablePath path = tableNames.tablePath(DEFAULT_DB, "union_read_limit");
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.STRING())
                        .column("dt", DataTypes.STRING());
        if (primaryKey) {
            schema.primaryKey("id", "dt");
        }
        long tableId =
                createTable(
                        path,
                        TableDescriptor.builder()
                                .schema(schema.build())
                                .distributedBy(1, "id")
                                .partitionedBy("dt")
                                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                                .property(
                                        ConfigOptions.TABLE_DATALAKE_FRESHNESS,
                                        Duration.ofMillis(500))
                                .build());

        PartitionSpec old = new PartitionSpec(Collections.singletonMap("dt", "old"));
        admin.createPartition(path, old, false).get();
        long partitionId = admin.listPartitionInfos(path, old).get().get(0).getPartitionId();
        writeRows(path, Arrays.asList(row(1, "a", "old"), row(2, "b", "old")), !primaryKey);
        JobClient tiering = buildTieringJob(execEnv);
        try {
            assertReplicaStatus(new TableBucket(tableId, partitionId, 0), 2L);
        } finally {
            tiering.cancel().get();
        }

        admin.dropPartition(path, old, false).get();
        PartitionSpec current = new PartitionSpec(Collections.singletonMap("dt", "new"));
        admin.createPartition(path, current, false).get();
        writeRows(path, Collections.singletonList(row(3, "c", "new")), !primaryKey);

        // Only one row remains in Fluss. Any two distinct rows must include a lake-only row.
        String query = "SELECT id, dt FROM " + path.getTableName() + " LIMIT 2";
        try (CloseableIterator<Row> rows = batchTEnv.executeSql(query).collect()) {
            assertThat(CollectionUtil.iteratorToList(rows))
                    .hasSize(2)
                    .doesNotHaveDuplicates()
                    .isSubsetOf(Row.of(1, "old"), Row.of(2, "old"), Row.of(3, "new"));
        }
    }
}
