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
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.row.compacted.NullableCompactedKeyEncoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.FlussPaths;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexTableInfoTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDeriveIndexTableInfo(boolean partitioned) {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.STRING())
                        .column("email", DataTypes.STRING())
                        .primaryKey("id", "pt")
                        .index("by_email", "email")
                        .build();
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(2, "id")
                        .property(ConfigOptions.TABLE_KV_FORMAT_VERSION, 1)
                        .property(ConfigOptions.TABLE_KV_TTL, Duration.ofHours(1));
        if (partitioned) {
            builder.partitionedBy("pt");
        }
        TablePath path = TablePath.of("db", "users");
        TableInfo main = TableInfo.of(path, 10, 3, builder.build(), "/data", 1, 2);
        IndexTableInfo index =
                IndexTableInfo.derive(
                        main,
                        schema.getIndexes().get(0),
                        11,
                        4,
                        Collections.singletonMap(ConfigOptions.TABLE_REPLICATION_FACTOR.key(), "3"),
                        "/index-data");
        assertThat(index)
                .isEqualTo(
                        IndexTableInfo.derive(
                                main,
                                schema.getIndexes().get(0),
                                11,
                                4,
                                Collections.singletonMap(
                                        ConfigOptions.TABLE_REPLICATION_FACTOR.key(), "3"),
                                "/index-data"));
        assertThat(index).isNotEqualTo(main);
        assertThat(main.isIndexTable()).isFalse();
        assertThat(index.isIndexTable()).isTrue();
        assertThat(index.getMainTableId()).isEqualTo(10);
        assertThat(index.getIndexName()).isEqualTo("by_email");
        assertThat(index.getNumBuckets()).isEqualTo(4);
        assertThat(index.getBucketKeys()).containsExactly("email");
        assertThat(index.getPartitionKeys()).isEmpty();
        assertThat(index.getPrimaryKeys())
                .containsExactly(
                        partitioned
                                ? new String[] {"email", "__partition_id", "id", "pt"}
                                : new String[] {"email", "id", "pt"});
        assertThat(index.getSchema().getColumn("email").getDataType().isNullable()).isTrue();
        TableConfig config = index.getTableConfig();
        assertThat(KeyEncoder.ofIndexKeyEncoder(index.getRowType(), index.getPrimaryKeys()))
                .isInstanceOf(NullableCompactedKeyEncoder.class);
        assertThat(config.getKvFormatVersion()).contains(1);
        assertThat(KvValueLayout.fromTableConfig(config))
                .isEqualTo(partitioned ? KvValueLayout.TAGGED : KvValueLayout.PLAIN);
        assertThat(config.getKvKeyLayout()).isEqualTo(KvKeyLayout.NAMESPACED);
        assertThat(config.getKvValueEncoding()).isEqualTo(KvValueEncoding.KEY_EXCLUDED);
        assertThat(config.getKvTTL()).isEmpty();
        assertThat(config.getReplicationFactor()).isEqualTo(3);
        assertThat(
                        FlussPaths.remoteIndexDir(
                                new FsPath("/index-data/kv"), path, 10, "by_email", 11))
                .isEqualTo(new FsPath("/index-data/kv/db/users-10/indexes/by_email-11"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReservedPartitionId(boolean primary) {
        Schema schema =
                Schema.newBuilder()
                        .column("__partition_id", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .primaryKey(primary ? "__partition_id" : "id", "pt")
                        .index("idx", primary ? "id" : "__partition_id")
                        .build();
        assertThatThrownBy(
                        () -> TableDescriptor.builder().schema(schema).partitionedBy("pt").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("__partition_id");
    }

    @Test
    void testNullablePrimaryKeyIsInternalAndPreserved() {
        Schema ordinary =
                Schema.newBuilder()
                        .fromSchema(Schema.newBuilder().column("key", DataTypes.INT()).build())
                        .primaryKey("key")
                        .build();
        Schema physical =
                Schema.newBuilder()
                        .column("key", DataTypes.INT())
                        .primaryKeyAllowingNullable(Collections.singletonList("key"))
                        .build();
        assertThat(ordinary.getColumn("key").getDataType().isNullable()).isFalse();
        Schema copy = Schema.newBuilder().fromSchema(physical).build();
        assertThat(copy.getColumn("key").getDataType().isNullable()).isTrue();
    }
}
