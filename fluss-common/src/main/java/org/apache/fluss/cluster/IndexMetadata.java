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

package org.apache.fluss.cluster;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TablePath;

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Identifies a physical index, its main table and its fixed bucket count. */
@Internal
public final class IndexMetadata {
    private final long indexTableId;
    private final long mainTableId;
    private final TablePath mainTablePath;
    private final String indexName;
    private final int bucketCount;

    /** Creates a resolved index. */
    public IndexMetadata(
            long indexTableId,
            long mainTableId,
            TablePath mainTablePath,
            String indexName,
            int bucketCount) {
        this.indexTableId = indexTableId;
        this.mainTableId = mainTableId;
        this.mainTablePath = checkNotNull(mainTablePath, "mainTablePath must not be null");
        this.indexName = checkNotNull(indexName, "indexName must not be null");
        checkArgument(!indexName.isEmpty(), "indexName must not be empty");
        checkArgument(bucketCount > 0, "bucketCount must be positive");
        this.bucketCount = bucketCount;
    }

    /** Returns the physical index ID. */
    public long getIndexTableId() {
        return indexTableId;
    }

    /** Returns the main table ID. */
    public long getMainTableId() {
        return mainTableId;
    }

    /** Returns the path of the main table. */
    public TablePath getMainTablePath() {
        return mainTablePath;
    }

    /** Returns the declared index name. */
    public String getIndexName() {
        return indexName;
    }

    /** Returns the bucket count regardless of leader availability. */
    public int getBucketCount() {
        return bucketCount;
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof IndexMetadata)) {
            return false;
        }
        IndexMetadata other = (IndexMetadata) obj;
        return indexTableId == other.indexTableId
                && mainTableId == other.mainTableId
                && bucketCount == other.bucketCount
                && mainTablePath.equals(other.mainTablePath)
                && indexName.equals(other.indexName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(indexTableId, mainTableId, mainTablePath, indexName, bucketCount);
    }

    @Override
    public String toString() {
        return "IndexMetadata{indexTableId="
                + indexTableId
                + ", mainTableId="
                + mainTableId
                + ", mainTablePath="
                + mainTablePath
                + ", indexName="
                + indexName
                + ", bucketCount="
                + bucketCount
                + "}";
    }
}
