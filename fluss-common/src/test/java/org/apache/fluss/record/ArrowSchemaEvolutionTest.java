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

package org.apache.fluss.record;

import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.types.DataField;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.Projection;
import org.apache.fluss.utils.UnshadedArrowReadUtils;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;

import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.testutils.DataTestUtils.createRecordsWithoutBaseLogOffset;
import static org.apache.fluss.types.DataTypes.ROW;
import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end projection and conversion of historical Arrow vectors. */
class ArrowSchemaEvolutionTest {
    @Test
    void testRepeatedAndMissingFieldsInOutputOrder() throws Exception {
        Schema writer = Schema.newBuilder().column("n", DataTypes.INT()).build();
        Schema reader =
                Schema.newBuilder()
                        .column("amount", DataTypes.BIGINT())
                        .column("n", DataTypes.INT())
                        .build();
        TableInfo table =
                TableInfo.of(
                        TablePath.of("db", "orders"),
                        1,
                        2,
                        TableDescriptor.builder().schema(reader).distributedBy(1).build(),
                        "file:///unused",
                        0,
                        0);
        MemoryLogRecords records =
                createRecordsWithoutBaseLogOffset(
                        writer.getRowType(),
                        1,
                        0L,
                        0L,
                        CURRENT_LOG_MAGIC_VALUE,
                        Arrays.asList(new Object[] {123}, new Object[] {456}),
                        LogFormat.ARROW,
                        true);
        LogRecordBatch batch = records.batches().iterator().next();
        try (LogRecordReadContext context =
                        LogRecordReadContext.createReadContext(
                                table,
                                true,
                                LogRecordReadContext.SchemaResolution.TARGET,
                                Projection.of(new int[] {1, 0, 0}),
                                new TestingSchemaGetter(1, writer),
                                null);
                ArrowBatchData data = batch.loadArrowBatch(context)) {
            assertThat(data.getVectorSchemaRoot().getFieldVectors()).hasSize(3);
            assertThat(data.getVectorSchemaRoot().getVector(0).getNullCount()).isEqualTo(2);
            assertThat(data.getVectorSchemaRoot().getVector(1).getObject(0)).isEqualTo(123L);
            assertThat(data.getVectorSchemaRoot().getVector(2).getObject(1)).isEqualTo(456L);
        }
    }

    @Test
    void testBatchPollingPreservesSourceMetadataAndReturnsReaderVectors() throws Exception {
        Schema writer =
                Schema.newBuilder()
                        .column("tiny", DataTypes.TINYINT())
                        .column("small", DataTypes.SMALLINT())
                        .column("f", DataTypes.FLOAT())
                        .column("cost", DataTypes.DECIMAL(18, 2))
                        .column(
                                "p",
                                ROW(
                                        DataTypes.FIELD("a", DataTypes.INT()),
                                        DataTypes.FIELD("b", DataTypes.INT())))
                        .build();
        RowType reader =
                ROW(
                        new DataField("tiny", DataTypes.SMALLINT(), 0),
                        new DataField("small", DataTypes.INT(), 1),
                        new DataField("f", DataTypes.DOUBLE(), 2),
                        new DataField("amount", DataTypes.DECIMAL(30, 2), 3),
                        new DataField(
                                "p",
                                ROW(
                                        new DataField("a", DataTypes.INT(), 5),
                                        new DataField("x", DataTypes.INT(), 7),
                                        new DataField("value", DataTypes.BIGINT(), 6)),
                                4));
        BigDecimal amount = new BigDecimal("1234567890123456.78");
        MemoryLogRecords records =
                createRecordsWithoutBaseLogOffset(
                        writer.getRowType(),
                        1,
                        42L,
                        123L,
                        CURRENT_LOG_MAGIC_VALUE,
                        Arrays.asList(
                                new Object[] {
                                    (byte) -1,
                                    (short) 512,
                                    1.5f,
                                    Decimal.fromBigDecimal(amount, 18, 2),
                                    new Object[] {3, 4}
                                },
                                new Object[] {null, null, null, null, null},
                                new Object[] {
                                    (byte) 5, (short) -8, -9.25f, null, new Object[] {0, null}
                                }),
                        LogFormat.ARROW,
                        true);
        LogRecordBatch batch = records.batches().iterator().next();
        try (LogRecordReadContext context =
                        LogRecordReadContext.createArrowReadContext(
                                reader, 2, new TestingSchemaGetter(1, writer));
                ArrowBatchData data = batch.loadArrowBatch(context)) {
            assertThat(data.getSchemaId()).isEqualTo(1);
            assertThat(data.getBaseLogOffset()).isEqualTo(42L);
            assertThat(data.getRecordCount()).isEqualTo(3);
            assertThat(data.getVectorSchemaRoot().getSchema())
                    .isEqualTo(UnshadedArrowReadUtils.toArrowSchema(reader));
            assertThat(data.getVectorSchemaRoot().getVector(0).getObject(0)).isEqualTo((short) -1);
            assertThat(data.getVectorSchemaRoot().getVector(1).getObject(0)).isEqualTo(512);
            assertThat(data.getVectorSchemaRoot().getVector(2).getObject(2)).isEqualTo(-9.25d);
            assertThat(data.getVectorSchemaRoot().getVector(3).getObject(0)).isEqualTo(amount);
            for (int i = 0; i < reader.getFieldCount(); i++) {
                assertThat(data.getVectorSchemaRoot().getVector(i).isNull(1)).isTrue();
            }
            assertThat(nestedValue(data, 0, 0)).isEqualTo(3);
            assertThat(nestedValue(data, 1, 0)).isNull();
            assertThat(nestedValue(data, 2, 0)).isEqualTo(4L);
            assertThat(nestedValue(data, 2, 2)).isNull();
        }
    }

    private static Object nestedValue(ArrowBatchData data, int field, int row) {
        return data.getVectorSchemaRoot()
                .getVector(4)
                .getChildrenFromFields()
                .get(field)
                .getObject(row);
    }
}
