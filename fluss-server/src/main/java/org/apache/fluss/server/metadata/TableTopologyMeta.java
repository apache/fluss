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

package org.apache.fluss.server.metadata;

import org.apache.fluss.metadata.TableInfo;

import java.util.Objects;

/** Immutable table layout. Existing partitions may have their own bucket counts. */
public final class TableTopologyMeta {
    private final boolean partitioned;
    private final int numBuckets;
    private final long bucketCountEpoch;

    TableTopologyMeta(TableInfo table) {
        this.partitioned = table.isPartitioned();
        this.numBuckets = table.getNumBuckets();
        this.bucketCountEpoch = table.getBucketCountEpoch();
    }

    /** Returns whether buckets belong to individual partitions. */
    public boolean isPartitioned() {
        return partitioned;
    }

    /** Returns the table bucket count, used as the default for new partitions. */
    public int getNumBuckets() {
        return numBuckets;
    }

    /** Returns the epoch fencing older bucket layouts. */
    public long getBucketCountEpoch() {
        return bucketCountEpoch;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof TableTopologyMeta)) {
            return false;
        }
        TableTopologyMeta other = (TableTopologyMeta) obj;
        return partitioned == other.partitioned
                && numBuckets == other.numBuckets
                && bucketCountEpoch == other.bucketCountEpoch;
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(partitioned, numBuckets, bucketCountEpoch);
    }

    /** {@inheritDoc} */
    @Override
    public String toString() {
        return "TableTopologyMeta{partitioned="
                + partitioned
                + ", numBuckets="
                + numBuckets
                + ", bucketCountEpoch="
                + bucketCountEpoch
                + '}';
    }
}
