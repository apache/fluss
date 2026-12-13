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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.server.metadata.PartitionTombstone;

import io.github.fluss_contrib.rocksdb.AbstractCompactionFilter;
import io.github.fluss_contrib.rocksdb.AbstractCompactionFilterFactory;
import io.github.fluss_contrib.rocksdb.FloorSetCompactionFilter;

import javax.annotation.Nullable;

import java.util.Optional;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Tag extraction for tagged values, with optional read visibility and RocksDB compaction filters.
 * For example, TTL-like tags need not filter reads.
 */
@Internal
public final class KvValueTagSpec {
    private final ToLongFunction<BinaryRow> tagProvider;
    @Nullable private final KvVisibilityFilter visibilityFilter;

    @Nullable
    private final Supplier<AbstractCompactionFilterFactory<?>> compactionFilterFactorySupplier;

    public KvValueTagSpec(
            ToLongFunction<BinaryRow> tagProvider,
            @Nullable KvVisibilityFilter visibilityFilter,
            @Nullable
                    Supplier<AbstractCompactionFilterFactory<?>> compactionFilterFactorySupplier) {
        this.tagProvider = checkNotNull(tagProvider);
        this.visibilityFilter = visibilityFilter;
        this.compactionFilterFactorySupplier = compactionFilterFactorySupplier;
    }

    /** Reads require a baseline; compaction retains everything until one arrives. */
    public static KvValueTagSpec forPartitionedIndex(
            IndexTableInfo indexTableInfo,
            Supplier<Optional<PartitionTombstone>> tombstoneSupplier) {
        long mainTableId = indexTableInfo.getMainTableId();
        int partitionIdPos =
                indexTableInfo.getRowType().getFieldIndex(IndexTableInfo.PARTITION_ID_COLUMN_NAME);
        checkArgument(
                partitionIdPos >= 0,
                "Partitioned index schema must contain %s.",
                IndexTableInfo.PARTITION_ID_COLUMN_NAME);
        return new KvValueTagSpec(
                row -> row.getLong(partitionIdPos),
                rawValue ->
                        !tombstoneSupplier
                                .get()
                                .orElseThrow(
                                        () ->
                                                new LeaderNotAvailableException(
                                                        "Partition tombstone baseline is not initialized for table "
                                                                + mainTableId))
                                .isTombstoned(KvValueLayout.TAGGED.readValueTag(rawValue)),
                () ->
                        new AbstractCompactionFilterFactory<FloorSetCompactionFilter>() {
                            @Override
                            public FloorSetCompactionFilter createCompactionFilter(
                                    AbstractCompactionFilter.Context context) {
                                return new FloorSetCompactionFilter(
                                        KvValueLayout.TAGGED.valueTagOffset(),
                                        -1L,
                                        tombstoneSupplier
                                                .get()
                                                .orElse(PartitionTombstone.EMPTY)
                                                .toArray());
                            }

                            @Override
                            public String name() {
                                return "IndexPartitionTombstoneCompactionFilterFactory";
                            }
                        });
    }

    public ToLongFunction<BinaryRow> getTagProvider() {
        return tagProvider;
    }

    @Nullable
    public KvVisibilityFilter getVisibilityFilter() {
        return visibilityFilter;
    }

    @Nullable
    public Supplier<AbstractCompactionFilterFactory<?>> getCompactionFilterFactorySupplier() {
        return compactionFilterFactorySupplier;
    }
}
