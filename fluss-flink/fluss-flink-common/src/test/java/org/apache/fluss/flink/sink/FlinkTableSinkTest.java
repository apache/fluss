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

package org.apache.fluss.flink.sink;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.StatisticsColumnsConfig;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FlinkTableSink}. */
class FlinkTableSinkTest {

    @Test
    void testDefaultModePreservesUpsertChangelog() {
        FlinkTableSink sink = createPkTableSink(false, false);
        ChangelogMode result = sink.getChangelogMode(ChangelogMode.all());
        assertThat(result.getContainedKinds())
                .containsExactlyInAnyOrder(RowKind.INSERT, RowKind.UPDATE_AFTER, RowKind.DELETE);
    }

    @Test
    void testIgnoreDeleteConflictsWithEnableRetract() {
        assertThatThrownBy(() -> createPkTableSink(true, true))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("sink.enable-retract")
                .hasMessageContaining("sink.ignore-delete");
    }

    @Test
    void testIgnoreDeleteWithoutRetractPreservesLegacyNegotiation() {
        FlinkTableSink sink = createPkTableSink(true, false);
        assertThat(sink.getChangelogMode(ChangelogMode.all()).getContainedKinds())
                .containsExactlyInAnyOrder(RowKind.INSERT, RowKind.UPDATE_AFTER, RowKind.DELETE);
    }

    @Test
    void testRetractPreservesRequestedChangelogMode() {
        FlinkTableSink sink = createPkTableSink(false, true);
        assertThat(sink.getChangelogMode(ChangelogMode.all())).isEqualTo(ChangelogMode.all());
        assertThat(sink.getChangelogMode(ChangelogMode.insertOnly()))
                .isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void testCopyPreservesRetract() {
        DynamicTableSink copy = createPkTableSink(false, true).copy();
        assertThat(copy.getChangelogMode(ChangelogMode.all())).isEqualTo(ChangelogMode.all());
    }

    @Test
    void testRetractRequiresAggregationTable() {
        assertThatThrownBy(() -> createPkTableSink(false, true, MergeEngineType.FIRST_ROW))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("sink.enable-retract requires an aggregation table");
    }

    @Test
    void testRetractRequiresIdempotenceEnabled() {
        Configuration nonIdempotentConf = new Configuration();
        nonIdempotentConf.set(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE, false);
        assertThatThrownBy(
                        () ->
                                createPkTableSink(
                                        false,
                                        true,
                                        MergeEngineType.AGGREGATION,
                                        nonIdempotentConf,
                                        Collections.emptySet()))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("client.writer.enable-idempotence");
    }

    @ParameterizedTest
    @ValueSource(strings = {"major", "minor", "value"})
    void testRejectUpdateOfCompositeSequenceGroup(String column) {
        FlinkTableSink sink = createCompositeSequenceGroupSink();
        Column other = Column.physical("other", DataTypes.INT());
        Column grouped = Column.physical(column, DataTypes.INT());

        assertThatThrownBy(() -> sink.applyRowLevelUpdate(Arrays.asList(other, grouped), null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("sequence group 'g'")
                .hasMessageContaining(column)
                .hasMessageContaining("INSERT INTO");
    }

    @Test
    void testUpdateUngroupedColumn() {
        FlinkTableSink sink = createCompositeSequenceGroupSink();
        Column other = Column.physical("other", DataTypes.INT());

        assertThat(sink.applyRowLevelUpdate(Collections.singletonList(other), null)).isNotNull();
    }

    @Test
    void testUpdateReportsFirstGroupedColumn() {
        FlinkTableSink sink = createCompositeSequenceGroupSink();
        Column other = Column.physical("other", DataTypes.INT());
        Column minor = Column.physical("minor", DataTypes.INT());
        Column major = Column.physical("major", DataTypes.INT());

        assertThatThrownBy(() -> sink.applyRowLevelUpdate(Arrays.asList(other, minor, major), null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("column 'minor'");
    }

    @Test
    void testSequenceGroupPartialUpdateValidationAndCopy() {
        DynamicTableSink copy = createCompositeSequenceGroupSink().copy();

        for (int[][] split : new int[][][] {{{0}, {1}}, {{0}, {1}, {2}}, {{0}, {2}, {3}}}) {
            assertThatThrownBy(
                            () ->
                                    copy.getSinkRuntimeProvider(
                                            new SinkRuntimeProviderContext(false, split)))
                    .isInstanceOf(ValidationException.class)
                    .hasMessageContaining("sequence group 'g' (ordered by [major, minor])");
        }
        copy.getSinkRuntimeProvider(
                new SinkRuntimeProviderContext(false, new int[][] {{0}, {1}, {2}, {3}}));
        copy.getSinkRuntimeProvider(new SinkRuntimeProviderContext(false, new int[][] {{0}, {4}}));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testWholeRowTargets(boolean autoIncrement) {
        Schema.SequenceGroup group =
                Schema.SequenceGroup.builder("g").sequenceBy("major").allColumns().build();
        FlinkTableSink sink =
                (FlinkTableSink)
                        createPkTableSink(
                                        false,
                                        false,
                                        null,
                                        new Configuration(),
                                        autoIncrement
                                                ? Collections.singleton("other")
                                                : Collections.emptySet(),
                                        group)
                                .copy();
        SinkRuntimeProviderContext projection =
                new SinkRuntimeProviderContext(false, new int[][] {{0}, {1}, {2}, {3}});
        if (autoIncrement) {
            assertThat(sink.getSinkRuntimeProvider(projection)).isNotNull();
        } else {
            assertThatThrownBy(() -> sink.getSinkRuntimeProvider(projection))
                    .isInstanceOf(ValidationException.class)
                    .hasMessageContaining("sequence group 'g'");
        }
        assertThatThrownBy(
                        () ->
                                sink.applyRowLevelUpdate(
                                        Collections.singletonList(
                                                Column.physical("minor", DataTypes.INT())),
                                        null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("sequence group 'g'");
    }

    private static FlinkTableSink createCompositeSequenceGroupSink() {
        Schema.SequenceGroup group =
                Schema.SequenceGroup.builder("g")
                        .sequenceBy("major", "minor")
                        .columns("value")
                        .build();
        return createPkTableSink(
                false, false, null, new Configuration(), Collections.emptySet(), group);
    }

    private static FlinkTableSink createPkTableSink(
            boolean sinkIgnoreDelete, boolean enableRetract) {
        return createPkTableSink(sinkIgnoreDelete, enableRetract, MergeEngineType.AGGREGATION);
    }

    private static FlinkTableSink createPkTableSink(
            boolean sinkIgnoreDelete, boolean enableRetract, MergeEngineType mergeEngine) {
        return createPkTableSink(
                sinkIgnoreDelete,
                enableRetract,
                mergeEngine,
                new Configuration(),
                Collections.emptySet());
    }

    private static FlinkTableSink createPkTableSink(
            boolean sinkIgnoreDelete,
            boolean enableRetract,
            MergeEngineType mergeEngine,
            Configuration flussConfig,
            Set<String> autoIncrementColumns,
            Schema.SequenceGroup... sequenceGroups) {
        return new FlinkTableSink(
                TablePath.of("test_db", "test_table"),
                flussConfig,
                RowType.of(
                        new LogicalType[] {
                            new IntType(),
                            new IntType(),
                            new IntType(),
                            new IntType(),
                            new IntType()
                        },
                        new String[] {"id", "value", "major", "minor", "other"}),
                new int[] {0}, // primary key on first column
                Collections.emptyList(),
                true, // streaming
                mergeEngine,
                null, // lakeFormat
                sinkIgnoreDelete,
                DeleteBehavior.IGNORE,
                1, // numBucket
                new ArrayList<>(),
                DistributionMode.BUCKET,
                StatisticsColumnsConfig.disabled(),
                null, // rangeDistributionColumns
                null, // producerId
                enableRetract,
                autoIncrementColumns,
                Arrays.asList(sequenceGroups));
    }
}
