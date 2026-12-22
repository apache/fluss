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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.client.table.scanner.batch.BatchScanUtils.collectRows;
import static org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorTestUtils.bitmap;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** IT case for {@link DeletionVectorLogSplitScanner}. */
class DeletionVectorLogSplitScannerITCase extends ClientToServerITCaseBase {

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("name", DataTypes.STRING())
                    .column("dt", DataTypes.STRING())
                    .primaryKey("id", "dt")
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testReadLiveRowsOfRange() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "test_read_live_rows");
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder().schema(SCHEMA).distributedBy(1, "id").build(),
                        false);
        TableBucket bucket = new TableBucket(tableId, 0);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "a", "p")); // 0: +I
            writer.upsert(row(2, "b", "p")); // 1: +I
            writer.flush();
            writer.upsert(row(1, "a2", "p")); // 2: -U, 3: +U
            writer.flush();
            writer.delete(row(2, "b", "p")); // 4: -D
            writer.upsert(row(3, "c", "p")); // 5: +I
            writer.flush();
            writer.upsert(row(4, "d", "p")); // 6: +I
            writer.flush();

            int[] nameAndId = {1, 0};
            assertThat(read(table, new DeletionVectorLogSplit(bucket, 0, 7, bitmap(0, 1)), null))
                    .containsExactly("1 a2", "3 c", "4 d");
            assertThat(
                            read(
                                    table,
                                    new DeletionVectorLogSplit(bucket, 0, 6, bitmap(0, 1)),
                                    nameAndId))
                    .containsExactly("1 a2", "3 c");
            // the change that supersedes 1 is past the end
            assertThat(read(table, new DeletionVectorLogSplit(bucket, 1, 4, null), nameAndId))
                    .containsExactly("2 b", "1 a2");
            // the range ends inside a batch
            assertThat(read(table, new DeletionVectorLogSplit(bucket, 0, 1, null), nameAndId))
                    .containsExactly("1 a");

            // a range that starts before the log, as if a part of it expired
            DeletionVectorLogSplit expired =
                    new DeletionVectorLogSplit(bucket, Long.MIN_VALUE, 1, null);
            assertThatThrownBy(() -> read(table, expired, null))
                    .rootCause()
                    .isInstanceOf(FetchException.class)
                    .hasMessageContaining("is out of range");
        }
    }

    @Test
    void testFailWhenPartitionIsDropped() throws Exception {
        TablePath tablePath = tableNames.tablePath("test_db", "test_dropped_partition");
        long tableId =
                createTable(
                        tablePath,
                        TableDescriptor.builder()
                                .schema(SCHEMA)
                                .distributedBy(1, "id")
                                .partitionedBy("dt")
                                .build(),
                        false);
        admin.createPartition(tablePath, newPartitionSpec("dt", "p1"), false).get();
        long partitionId = admin.listPartitionInfos(tablePath).get().get(0).getPartitionId();
        TableBucket bucket = new TableBucket(tableId, partitionId, 0);
        try (Table table = conn.getTable(tablePath)) {
            UpsertWriter writer = table.newUpsert().createWriter();
            writer.upsert(row(1, "a", "p1"));
            writer.flush();
            DeletionVectorLogSplit split = new DeletionVectorLogSplit(bucket, 0, 2, null);
            assertThat(read(table, new DeletionVectorLogSplit(bucket, 0, 1, null), null))
                    .containsExactly("1 a");

            admin.dropPartition(tablePath, newPartitionSpec("dt", "p1"), false).get();
            assertThatThrownBy(() -> read(table, split, null))
                    .rootCause()
                    .isInstanceOf(PartitionNotExistException.class)
                    .hasMessageContaining("was dropped while its log was read");
        }
    }

    private List<String> read(
            Table table, DeletionVectorLogSplit split, @Nullable int[] projectedFields)
            throws Exception {
        List<String> rows = new ArrayList<>();
        int id = projectedFields == null ? 0 : 1;
        collectRows(new DeletionVectorLogSplitScanner(admin, table, split, projectedFields))
                .forEach(row -> rows.add(row.getInt(id) + " " + row.getString(1 - id)));
        return rows;
    }
}
