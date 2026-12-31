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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.annotation.Internal;

import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.util.Map;

/**
 * The deletion vectors of a bucket. Together with a lake snapshot, they leave the rows that are
 * live at the log end offset.
 */
@Internal
public final class BucketDeletionVectors {

    private final long lakeSnapshotId;
    private final long logStartOffset;
    private final long logEndOffset;
    private final Roaring64NavigableMap logDeletionVector;
    private final Map<String, Roaring64NavigableMap> lakeDeletionVectors;

    BucketDeletionVectors(
            long lakeSnapshotId,
            long logStartOffset,
            long logEndOffset,
            Roaring64NavigableMap logDeletionVector,
            Map<String, Roaring64NavigableMap> lakeDeletionVectors) {
        this.lakeSnapshotId = lakeSnapshotId;
        this.logStartOffset = logStartOffset;
        this.logEndOffset = logEndOffset;
        this.logDeletionVector = logDeletionVector;
        this.lakeDeletionVectors = lakeDeletionVectors;
    }

    /** Returns the lake snapshot they are on, -1 for the empty lake. */
    public long getLakeSnapshotId() {
        return lakeSnapshotId;
    }

    /** Returns the first log offset they cover, the lake snapshot's readable offset. */
    public long getLogStartOffset() {
        return logStartOffset;
    }

    /** Returns the log offset they cover up to, exclusive. */
    public long getLogEndOffset() {
        return logEndOffset;
    }

    /** Returns the log offsets of superseded versions. */
    public Roaring64NavigableMap getLogDeletionVector() {
        return logDeletionVector;
    }

    /** Returns the lake deletion vectors by data file. */
    public Map<String, Roaring64NavigableMap> getLakeDeletionVectors() {
        return lakeDeletionVectors;
    }
}
