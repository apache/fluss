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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.table.getter.PartitionGetter;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.RowType;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;

import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Extracts partition names for the existing partition dynamic shuffle. */
@Internal
public final class PartitionShuffleKeyExtractor implements ShuffleKeyExtractor<String> {
    private static final long serialVersionUID = 1L;

    private final RowType rowType;
    private final List<String> partitionKeys;
    private transient PartitionGetter getter;

    /** Creates an extractor for non-empty partition columns. */
    public PartitionShuffleKeyExtractor(RowType rowType, List<String> partitionKeys) {
        checkArgument(
                partitionKeys != null && !partitionKeys.isEmpty(),
                "Partition keys cannot be empty.");
        this.rowType = rowType;
        this.partitionKeys = new ArrayList<>(partitionKeys);
    }

    @Override
    public String getKey(InternalRow row) {
        if (getter == null) {
            getter = new PartitionGetter(rowType, partitionKeys);
        }
        return getter.getPartition(row);
    }

    @Override
    public TypeSerializer<String> createSerializer() {
        return StringSerializer.INSTANCE;
    }
}
