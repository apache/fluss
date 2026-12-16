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

package org.apache.fluss.server.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.bucketing.FlussBucketingFunction;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.RowEncoder;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Projects source rows to logical DATA rows. Storage tags and progress belong to the target. */
@NotThreadSafe
@Internal
final class IndexReplicationEncoder {
    final IndexTableInfo indexTable;
    private final IndexVisibility visibility;
    private final int[] indexedFieldIndices;
    private final InternalRow.FieldGetter[] fieldGetters;
    private final RowEncoder rowEncoder;
    private final KeyEncoder dataKeyEncoder;
    private final KeyEncoder bucketKeyEncoder;

    IndexReplicationEncoder(
            Schema.Index index,
            TableInfo mainTable,
            TableBucket sourceBucket,
            IndexTableInfo indexTable) {
        checkArgument(
                sourceBucket.getTableId() == mainTable.getTableId(),
                "Source bucket belongs to another table");
        checkArgument(
                indexTable.getMainTableId() == mainTable.getTableId(),
                "Index belongs to another table");
        checkArgument(
                indexTable.getIndexName().equals(index.getIndexName()), "Index name mismatch");
        this.indexTable = indexTable;
        this.visibility = index.getVisibility();
        Long partitionId = sourceBucket.getPartitionId();
        checkArgument(
                mainTable.isPartitioned() == (partitionId != null),
                "Source partition does not match main table");
        indexedFieldIndices = mainTable.getSchema().getColumnIndexes(index.getColumnNames());
        RowType mainRowType = mainTable.getRowType();
        RowType physicalRowType = indexTable.getRowType();
        fieldGetters = new InternalRow.FieldGetter[physicalRowType.getFieldCount()];
        for (int i = 0; i < fieldGetters.length; i++) {
            String name = physicalRowType.getFields().get(i).getName();
            if (partitionId != null && IndexTableInfo.PARTITION_ID_COLUMN_NAME.equals(name)) {
                fieldGetters[i] = ignored -> partitionId;
            } else {
                int position = mainRowType.getFieldIndex(name);
                fieldGetters[i] =
                        InternalRow.createFieldGetter(mainRowType.getTypeAt(position), position);
            }
        }
        rowEncoder = RowEncoder.create(indexTable.getTableConfig().getKvFormat(), physicalRowType);
        dataKeyEncoder =
                KeyEncoder.ofIndexKeyEncoder(physicalRowType, indexTable.getPhysicalPrimaryKeys());
        bucketKeyEncoder =
                indexTable.isDefaultBucketKey()
                        ? dataKeyEncoder
                        : KeyEncoder.ofIndexKeyEncoder(physicalRowType, indexTable.getBucketKeys());
    }

    static List<IndexReplicationEncoder> createAll(
            TableInfo mainTable,
            TableBucket sourceBucket,
            Map<String, IndexTableInfo> indexTables) {
        List<IndexReplicationEncoder> encoders = new ArrayList<>();
        for (Schema.Index index : mainTable.getSchema().getIndexes()) {
            encoders.add(
                    new IndexReplicationEncoder(
                            index,
                            mainTable,
                            sourceBucket,
                            checkNotNull(
                                    indexTables.get(index.getIndexName()), index.getIndexName())));
        }
        return encoders;
    }

    boolean isSync() {
        return visibility == IndexVisibility.SYNC;
    }

    @Nullable
    IndexEntry encodeDataEntry(InternalRow row) {
        for (int field : indexedFieldIndices) {
            if (row.isNullAt(field)) {
                return null;
            }
        }
        rowEncoder.startNewRow();
        for (int i = 0; i < fieldGetters.length; i++) {
            rowEncoder.encodeField(i, fieldGetters[i].getFieldOrNull(row));
        }
        BinaryRow value = rowEncoder.finishRow();
        byte[] key = dataKeyEncoder.encodeKey(value);
        byte[] bucketKey =
                bucketKeyEncoder == dataKeyEncoder ? key : bucketKeyEncoder.encodeKey(value);
        int bucket = FlussBucketingFunction.bucketForRowKey(bucketKey, indexTable.getNumBuckets());
        return new IndexEntry(key, value, bucket);
    }

    /** Only the key and bucket remain stable across encoding calls. */
    static final class IndexEntry {
        final byte[] key;
        final BinaryRow value;
        final int targetBucket;

        private IndexEntry(byte[] key, BinaryRow value, int targetBucket) {
            this.key = key;
            this.value = value;
            this.targetBucket = targetBucket;
        }
    }
}
