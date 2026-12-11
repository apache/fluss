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

package org.apache.fluss.metadata;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the schema and routing contracts of log tables with deduplication. */
class DeduplicationTableTest {

    @Test
    void testDescriptorRoundTripPreservesNullableDedupKeysWithoutPrimaryKey() {
        TableDescriptor descriptor = deduplicatingTable("tenant, id").build();
        TableDescriptor restored = TableDescriptor.fromJsonBytes(descriptor.toJsonBytes());

        assertThat(restored).isEqualTo(descriptor);
        assertThat(restored.hasPrimaryKey()).isFalse();
        assertThat(restored.hasDedupKeys()).isTrue();
        assertThat(restored.getDedupKeys()).containsExactly("tenant", "id");
        assertThat(restored.getSchema().getColumn("id").getDataType().isNullable()).isTrue();
        assertThat(restored.getSchema().getColumn("tenant").getDataType().isNullable()).isFalse();
    }

    @Test
    void testRejectsInvalidDeduplicationKeys() {
        assertThatThrownBy(() -> deduplicatingTable("id, ").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("blank");
        assertThatThrownBy(() -> deduplicatingTable("id, id").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate");
        assertThatThrownBy(() -> deduplicatingTable("missing").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing");
        assertThatThrownBy(
                        () ->
                                TableDescriptor.builder()
                                        .schema(schemaBuilder().primaryKey("tenant").build())
                                        .property(ConfigOptions.TABLE_DEDUP_KEYS, "id")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot be combined");
    }

    @Test
    void testDefaultRoutingUsesNonPartitionDeduplicationColumns() {
        TableDescriptor descriptor =
                deduplicatingTable("dt, tenant, id").partitionedBy("dt").distributedBy(8).build();

        assertThat(descriptor.hasPrimaryKey()).isFalse();
        assertThat(descriptor.isDefaultBucketKey()).isTrue();
        assertThat(descriptor.getBucketKeys()).containsExactly("tenant", "id");
        TableInfo tableInfo =
                TableInfo.of(TablePath.of("db", "events"), 1L, 1, descriptor, null, 0L, 0L);
        assertThat(tableInfo.hasPrimaryKey()).isFalse();
        assertThat(tableInfo.hasDedupKeys()).isTrue();
        assertThat(tableInfo.isDefaultBucketKey()).isTrue();
        assertThat(tableInfo.getDedupKeys()).containsExactly("dt", "tenant", "id");
        assertThat(tableInfo.getPhysicalDedupKeys()).containsExactly("tenant", "id");
    }

    @Test
    void testAllowsBucketKeySubsetButRejectsUnrelatedRouting() {
        assertThat(
                        deduplicatingTable("dt, tenant, id")
                                .partitionedBy("dt")
                                .distributedBy(8, "tenant")
                                .build()
                                .getBucketKeys())
                .containsExactly("tenant");
        assertThatThrownBy(
                        () ->
                                deduplicatingTable("dt, tenant, id")
                                        .partitionedBy("dt")
                                        .distributedBy(8, "payload")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("deduplication");
    }

    @Test
    void testPartitionColumnsMustBelongToDeduplicationKey() {
        assertThatThrownBy(() -> deduplicatingTable("id").partitionedBy("dt").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Partition");
        assertThatThrownBy(() -> deduplicatingTable("dt").partitionedBy("dt").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-partition");
    }

    private static TableDescriptor.Builder deduplicatingTable(String keys) {
        return TableDescriptor.builder()
                .schema(schemaBuilder().build())
                .property(ConfigOptions.TABLE_DEDUP_KEYS, keys);
    }

    private static Schema.Builder schemaBuilder() {
        return Schema.newBuilder()
                .column("dt", DataTypes.STRING())
                .column("tenant", DataTypes.STRING().copy(false))
                .column("id", DataTypes.BIGINT())
                .column("payload", DataTypes.STRING());
    }
}
