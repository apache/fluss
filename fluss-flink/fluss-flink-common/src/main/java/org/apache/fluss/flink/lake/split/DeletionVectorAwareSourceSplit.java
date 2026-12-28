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

package org.apache.fluss.flink.lake.split;

import org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorAwareSplit;
import org.apache.fluss.flink.source.split.SourceSplitBase;

import javax.annotation.Nullable;

import java.util.Objects;

/** The Flink split of a {@link DeletionVectorAwareSplit}. */
public class DeletionVectorAwareSourceSplit extends SourceSplitBase {

    public static final byte DELETION_VECTOR_AWARE_SPLIT_KIND = -3;

    private final DeletionVectorAwareSplit split;

    private final int splitIndex;

    private final long recordsToSkip;

    public DeletionVectorAwareSourceSplit(
            DeletionVectorAwareSplit split,
            @Nullable String partitionName,
            int splitIndex,
            long recordsToSkip) {
        super(split.getTableBucket(), partitionName);
        this.split = split;
        this.splitIndex = splitIndex;
        this.recordsToSkip = recordsToSkip;
    }

    public DeletionVectorAwareSplit getSplit() {
        return split;
    }

    public int getSplitIndex() {
        return splitIndex;
    }

    public long getRecordsToSkip() {
        return recordsToSkip;
    }

    @Override
    public String splitId() {
        return toSplitId("deletion-vector-aware-", tableBucket) + "-" + splitIndex;
    }

    @Override
    public boolean isLakeSplit() {
        return true;
    }

    @Override
    public byte splitKind() {
        return DELETION_VECTOR_AWARE_SPLIT_KIND;
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && splitIndex == ((DeletionVectorAwareSourceSplit) o).splitIndex;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), splitIndex);
    }

    @Override
    public String toString() {
        return "DeletionVectorAwareSourceSplit{"
                + "split="
                + split.getClass().getSimpleName()
                + ", recordsToSkip="
                + recordsToSkip
                + ", splitIndex="
                + splitIndex
                + ", tableBucket="
                + tableBucket
                + ", partitionName='"
                + partitionName
                + '\''
                + '}';
    }
}
