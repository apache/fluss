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

import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.sink.shuffle.DistributionMode;
import org.apache.fluss.metadata.DeleteBehavior;
import org.apache.fluss.metadata.MergeEngineType;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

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
    void testIgnoreDeleteRetainsLegacyNegotiationWhenRetractEnabled() {
        FlinkTableSink sink = createPkTableSink(true, true);
        assertThat(sink.getChangelogMode(ChangelogMode.all()).contains(RowKind.UPDATE_BEFORE))
                .isFalse();
    }

    private static FlinkTableSink createPkTableSink(
            boolean sinkIgnoreDelete, boolean enableRetract) {
        return new FlinkTableSink(
                TablePath.of("test_db", "test_table"),
                new Configuration(),
                org.apache.flink.table.types.logical.RowType.of(
                        new org.apache.flink.table.types.logical.LogicalType[] {
                            new org.apache.flink.table.types.logical.IntType(),
                            new org.apache.flink.table.types.logical.IntType(),
                            new org.apache.flink.table.types.logical.IntType()
                        },
                        new String[] {"id", "value", "other"}),
                new int[] {0}, // primary key on first column
                Collections.emptyList(),
                true, // streaming
                MergeEngineType.AGGREGATION,
                null, // lakeFormat
                sinkIgnoreDelete,
                DeleteBehavior.IGNORE,
                1, // numBucket
                new ArrayList<>(),
                DistributionMode.BUCKET,
                null, // producerId
                enableRetract,
                null);
    }
}
