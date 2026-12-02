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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.client.admin.ClientToServerITCaseBase;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.row.BinaryString.fromString;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests Java client append and scan of complete Variant values in Arrow log batches. */
class VariantArrowITCase extends ClientToServerITCaseBase {

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testAppendAndScanAcrossBatches() throws Exception {
        TablePath tablePath = tableNames.tablePath("variant_db", "arrow_variants");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payload", DataTypes.VARIANT())
                        .column("label", DataTypes.STRING())
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1)
                        .logFormat(LogFormat.ARROW)
                        .build();
        createTable(tablePath, descriptor, false);

        Variant[] values = {
            Variant.fromJson("{\"name\":\"object\",\"nested\":{\"a\":[1,true,null]}}"),
            Variant.fromJson("[1,\"array\",{}]"),
            Variant.fromJson("123"),
            Variant.fromJson("\"scalar\""),
            Variant.fromJson("false"),
            null,
            Variant.fromJson("null")
        };
        List<Variant> expected = new ArrayList<>();
        try (Table table = conn.getTable(tablePath)) {
            AppendWriter writer = table.newAppend().createWriter();
            for (int batch = 0; batch < 3; batch++) {
                for (int i = 0; i < values.length; i++) {
                    Variant value = values[(i + batch * 5) % values.length];
                    writer.append(
                            GenericRow.of(
                                    expected.size(), value, fromString("row-" + expected.size())));
                    expected.add(value);
                }
                writer.flush();
            }
            assertRows(table, expected, false);
            assertRows(table, expected, true);
        }
    }

    private static void assertRows(Table table, List<Variant> expected, boolean projected)
            throws Exception {
        try (LogScanner scanner =
                projected
                        ? table.newScan().project(new int[] {1, 0}).createLogScanner()
                        : table.newScan().createLogScanner()) {
            scanner.subscribeFromBeginning(0);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            int count = 0;
            int idColumn = projected ? 1 : 0;
            int variantColumn = projected ? 0 : 1;
            while (count < expected.size() && System.nanoTime() < deadline) {
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    InternalRow row = record.getRow();
                    assertThat(row.getFieldCount()).isEqualTo(projected ? 2 : 3);
                    assertThat(row.getInt(idColumn)).isEqualTo(count);
                    if (!projected) {
                        assertThat(row.getString(2).toString()).isEqualTo("row-" + count);
                    }
                    Variant value = expected.get(count++);
                    assertThat(row.isNullAt(variantColumn)).isEqualTo(value == null);
                    if (value != null) {
                        Variant actual = row.getVariant(variantColumn);
                        assertThat(actual.metadata()).isEqualTo(value.metadata());
                        assertThat(actual.value()).isEqualTo(value.value());
                        assertThat(actual.toJson()).isEqualTo(value.toJson());
                        assertThat(actual.isNull()).isEqualTo(value.isNull());
                    }
                }
            }
            assertThat(count).isEqualTo(expected.size());
        }
    }
}
