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

package org.apache.fluss.server.kv;

import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.rpc.messages.PutIndexRequest;
import org.apache.fluss.server.coordinator.MetadataManager;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.ZkVersion;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.BytesUtils;

import javax.annotation.Nullable;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Helpers for secondary index replication tests. */
public final class SecondaryIndexTestUtils {
    private SecondaryIndexTestUtils() {}

    static TableDescriptor indexTableDescriptor(boolean partitioned, int buckets) {
        Schema.Builder schema =
                Schema.newBuilder().column("id", DataTypes.INT()).column("v", DataTypes.INT());
        TableDescriptor.Builder descriptor = TableDescriptor.builder().distributedBy(buckets);
        if (partitioned) {
            schema.column("pt", DataTypes.STRING()).primaryKey("id", "pt");
            descriptor.partitionedBy("pt");
        } else {
            schema.primaryKey("id");
        }
        return descriptor.schema(schema.index("by_v", "v").build()).build();
    }

    /** Registers the owner and its index with the given bucket assignment. */
    public static IndexTableInfo registerIndex(
            MetadataManager manager,
            ZooKeeperClient zkClient,
            TablePath tablePath,
            String remoteDataDir,
            TableAssignment assignment,
            boolean partitioned)
            throws Exception {
        TableDescriptor descriptor =
                indexTableDescriptor(partitioned, assignment.getBuckets().size())
                        .withReplicationFactor(
                                assignment.getBucketAssignment(0).getReplicas().size());
        manager.createDatabase(tablePath.getDatabaseName(), DatabaseDescriptor.EMPTY, true);
        manager.createTableWithIndexes(
                tablePath,
                remoteDataDir,
                descriptor,
                partitioned ? null : assignment,
                Collections.singletonMap("by_v", assignment),
                ZkVersion.MATCH_ANY_VERSION.getVersion(),
                false);
        return zkClient.getIndexRegistrations(tablePath, descriptor.getSchema())
                .get("by_v")
                .toIndexTableInfo(manager.getTable(tablePath), "by_v")
                .get();
    }

    /** Encodes the physical primary key of an index row. */
    public static byte[] indexKey(TableInfo indexTable, BinaryRow row) {
        return KeyEncoder.ofIndexKeyEncoder(
                        indexTable.getRowType(), indexTable.getPhysicalPrimaryKeys())
                .encodeKey(row);
    }

    /** Builds a compacted index batch, empty when no key is supplied. */
    public static byte[] indexBatch(@Nullable byte[] key, @Nullable BinaryRow row)
            throws Exception {
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        IndexTableInfo.INDEX_SCHEMA_ID,
                        1024,
                        new UnmanagedPagedOutputView(1024),
                        KvFormat.COMPACTED)) {
            if (key != null) {
                builder.append(key, row);
            }
            return BytesUtils.toArray(builder.build().getByteBuf().nioBuffer());
        }
    }

    static PutIndexRequest putIndexRequest(
            long mainTableId, long indexTableId, long windowEndOffset, byte[] records) {
        PutIndexRequest request =
                new PutIndexRequest()
                        .setIndexTableId(indexTableId)
                        .setMainTableId(mainTableId)
                        .setTimeoutMs(30000);
        request.addBucketsReq()
                .setIndexBucketId(0)
                .setSourceBucketId(0)
                .setWindowEndOffset(windowEndOffset)
                .setRecords(records);
        return request;
    }

    static byte[] progressKey(SystemKvCodec codec, long partitionId) {
        KvSystemRecord progress =
                KvSystemRecord.upsert(
                        KvNamespace.INDEX_PROGRESS, GenericRow.of(partitionId, 0, 0L));
        return codec.encodeSystemRecords(Collections.singletonList(progress)).get(0).key;
    }

    /** Checks the progress of source bucket zero on an unpartitioned table. */
    public static void assertPlainProgress(KvTablet tablet, long end) throws Exception {
        SystemKvCodec codec = new SystemKvCodec(KvValueLayout.PLAIN);
        byte[] key = progressKey(codec, -1L);
        byte[] value = tablet.getRocksDBKv().get(key);
        assertThat(
                        codec.decodeValue(KvNamespace.INDEX_PROGRESS, key, value)
                                .getLong(SystemKvCodec.INDEX_PROGRESS_OFFSET_FIELD_INDEX))
                .isEqualTo(end);
    }

    /** Checks the flushed data and progress for source bucket zero. */
    public static void assertTaggedWindow(
            KvTablet tablet, byte[] key, long partitionId, long windowEndOffset) throws Exception {
        SystemKvCodec codec = new SystemKvCodec(KvValueLayout.TAGGED);
        byte[] progressKey = progressKey(codec, partitionId);
        byte[] progress = tablet.getRocksDBKv().get(progressKey);
        byte[] data =
                tablet.getRocksDBKv().get(KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, key));
        assertThat(KvValueLayout.TAGGED.readValueTag(data)).isEqualTo(partitionId);
        assertThat(KvValueLayout.TAGGED.readValueTag(progress)).isEqualTo(partitionId);
        assertThat(
                        codec.decodeValue(KvNamespace.INDEX_PROGRESS, progressKey, progress)
                                .getLong(SystemKvCodec.INDEX_PROGRESS_OFFSET_FIELD_INDEX))
                .isEqualTo(windowEndOffset);
    }
}
