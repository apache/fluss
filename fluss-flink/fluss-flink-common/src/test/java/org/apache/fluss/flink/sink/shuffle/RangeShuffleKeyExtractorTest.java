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

package org.apache.fluss.flink.sink.shuffle;

import org.apache.fluss.config.StatisticsColumnsConfig;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.flink.sink.shuffle.RangeShuffleKeyExtractor.resolveColumns;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests range key resolution, comparison and serialization. */
class RangeShuffleKeyExtractorTest {
    private static final RowType ROW_TYPE =
            RowType.builder()
                    .field("dt", DataTypes.STRING())
                    .field("region", DataTypes.STRING())
                    .field("device_id", DataTypes.INT())
                    .field("payload", DataTypes.BYTES())
                    .build();

    @Test
    void testDefaultAndExplicitColumns() {
        List<String> partition = Collections.singletonList("dt");
        StatisticsColumnsConfig statistics =
                StatisticsColumnsConfig.of(Arrays.asList("region", "device_id", "dt"));
        assertThat(resolveColumns(partition, statistics, null))
                .containsExactly("dt", "region", "device_id");
        assertThat(resolveColumns(Collections.emptyList(), statistics, null))
                .containsExactly("region", "device_id", "dt");
        assertThat(resolveColumns(partition, StatisticsColumnsConfig.disabled(), null))
                .containsExactly("dt");
        assertThat(resolveColumns(partition, statistics, "device_id, dt, payload"))
                .containsExactly("dt", "device_id", "payload");
        assertThat(
                        resolveColumns(
                                Collections.emptyList(),
                                StatisticsColumnsConfig.disabled(),
                                "device_id"))
                .containsExactly("device_id");
        assertThat(resolveColumns(partition, StatisticsColumnsConfig.all(), "device_id"))
                .containsExactly("dt", "device_id");
    }

    @Test
    void testInvalidConfigurations() {
        assertThatThrownBy(
                        () ->
                                extractor(
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.disabled(),
                                        null))
                .hasMessageContaining("ADAPTIVE_RANGE requires");
        assertThatThrownBy(
                        () ->
                                extractor(
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.all(),
                                        null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sink.range-distribution.columns")
                .hasMessageContaining("table.statistics.columns");
        assertThatThrownBy(
                        () ->
                                resolveColumns(
                                        Collections.singletonList("dt"),
                                        StatisticsColumnsConfig.all(),
                                        null))
                .hasMessageContaining("sink.range-distribution.columns");
        for (String columns : Arrays.asList("", "device_id,", "device_id,device_id", "missing")) {
            assertThatThrownBy(
                            () ->
                                    extractor(
                                            Collections.emptyList(),
                                            StatisticsColumnsConfig.disabled(),
                                            columns))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(
                        () ->
                                RangeShuffleKeyExtractor.create(
                                        RowType.builder()
                                                .field("items", DataTypes.ARRAY(DataTypes.INT()))
                                                .build(),
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.disabled(),
                                        "items"))
                .hasMessageContaining("Unsupported ADAPTIVE_RANGE column type");
    }

    @Test
    void testTypedOrderingAndOwnedKeys() {
        RangeShuffleKeyExtractor extractor =
                extractor(
                        Collections.singletonList("dt"),
                        StatisticsColumnsConfig.disabled(),
                        "region,device_id,payload");
        byte[] region = new byte[] {'a'};
        byte[] payload = new byte[] {1};
        GenericRow input =
                GenericRow.of(
                        BinaryString.fromString("2026-11-16"),
                        BinaryString.fromBytes(region),
                        2,
                        payload);
        Row key = extractor.getKey(input);
        Row equal = extractor.getKey(input);
        region[0] = 'z';
        payload[0] = 2;
        input.setField(2, 10);
        assertThat(key).isEqualTo(equal);
        assertThat((byte[]) key.getField(1)).containsExactly((byte) 'a');
        assertThat((byte[]) key.getField(3)).containsExactly((byte) 1);
        assertThat(key.hashCode()).isEqualTo(equal.hashCode());
        assertThat(extractor.compare(key, extractor.getKey(input))).isNegative();
        RangeShuffleKeyExtractor numbers =
                extractor(Collections.emptyList(), StatisticsColumnsConfig.disabled(), "device_id");
        assertThat(numbers.compare(Row.of(2), Row.of(10))).isNegative();
        assertThat(numbers.compare(Row.of(-10), Row.of(2))).isNegative();
        assertThat(numbers.compare(Row.of((Object) null), Row.of(-10))).isNegative();
        RangeShuffleKeyExtractor bytes =
                extractor(Collections.emptyList(), StatisticsColumnsConfig.disabled(), "payload");
        assertThat(bytes.compare(Row.of(new byte[] {127}), Row.of(new byte[] {(byte) 128})))
                .isNegative();
    }

    @Test
    void testStatisticsSerializationAndCopy() throws Exception {
        RowType type =
                RowType.builder()
                        .field("amount", DataTypes.DECIMAL(20, 3))
                        .field("time", DataTypes.TIMESTAMP(9))
                        .field("instant", DataTypes.TIMESTAMP_LTZ(9))
                        .field("name", DataTypes.STRING())
                        .build();
        RangeShuffleKeyExtractor extractor =
                RangeShuffleKeyExtractor.create(
                        type,
                        Collections.emptyList(),
                        StatisticsColumnsConfig.of(type.getFieldNames()),
                        null);
        Row key =
                extractor.getKey(
                        GenericRow.of(
                                Decimal.fromBigDecimal(new BigDecimal("123.456"), 20, 3),
                                TimestampNtz.fromLocalDateTime(
                                        LocalDateTime.of(2026, 11, 16, 1, 2, 3, 123456789)),
                                TimestampLtz.fromInstant(
                                        Instant.parse("2026-11-16T01:02:03.123456789Z")),
                                BinaryString.fromString("hello")));
        DataStatistics<Row> statistics = new DataStatistics<>();
        statistics.add(key, 17);
        statistics.add(new Row(4), 3);
        DataStatisticsSerializer<Row> serializer =
                new DataStatisticsSerializer<>(extractor.createSerializer());
        byte[] bytes = StatisticsUtil.serializeDataStatistics(statistics, serializer);
        assertThat(StatisticsUtil.deserializeDataStatistics(bytes, serializer))
                .isEqualTo(statistics);
        DataStatistics<Row> copy = serializer.copy(statistics);
        ((byte[]) key.getField(3))[0] = 'x';
        assertThat(copy).isEqualTo(StatisticsUtil.deserializeDataStatistics(bytes, serializer));

        DataOutputSerializer out = new DataOutputSerializer(128);
        TypeSerializerSnapshot.writeVersionedSnapshot(out, serializer.snapshotConfiguration());
        TypeSerializerSnapshot<DataStatistics<Row>> snapshot =
                TypeSerializerSnapshot.readVersionedSnapshot(
                        new DataInputDeserializer(out.getCopyOfBuffer()),
                        getClass().getClassLoader());
        TypeSerializer<DataStatistics<Row>> restored = snapshot.restoreSerializer();
        assertThat(restored).isEqualTo(serializer);
        assertThat(StatisticsUtil.deserializeDataStatistics(bytes, restored)).isEqualTo(copy);
    }

    @Test
    void testPartitionPrefixUsesTypedNullSafeComparison() {
        RangeShuffleKeyExtractor extractor =
                extractor(
                        Arrays.asList("dt", "region"),
                        StatisticsColumnsConfig.disabled(),
                        "device_id");
        Row key = Row.of(null, new byte[] {'a'}, 10);
        assertThat(extractor.samePartition(key, Row.of(null, new byte[] {'a'}, 20))).isTrue();
        assertThat(extractor.samePartition(key, Row.of(null, new byte[] {'b'}, 10))).isFalse();
        assertThat(extractor.samePartition(key, Row.of(new byte[] {'p'}, new byte[] {'a'}, 10)))
                .isFalse();
        assertThat(
                        extractor(
                                        Collections.emptyList(),
                                        StatisticsColumnsConfig.disabled(),
                                        "device_id")
                                .samePartition(Row.of(1), Row.of(2)))
                .isTrue();
    }

    private static RangeShuffleKeyExtractor extractor(
            List<String> partitions, StatisticsColumnsConfig statistics, String explicit) {
        return RangeShuffleKeyExtractor.create(ROW_TYPE, partitions, statistics, explicit);
    }
}
