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

package org.apache.fluss.client.lookup;

import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.exception.InvalidBucketRoutingException;
import org.apache.fluss.exception.InvalidMetadataException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.metadata.TableBucket;

/** Preserves the resolved index generation across retries and metadata eviction. */
final class IndexPrefixLookupQuery extends PrefixLookupQuery {
    private final IndexMetadata index;

    IndexPrefixLookupQuery(IndexMetadata index, int bucket, byte[] key, int maxCandidates) {
        super(
                index.getMainTablePath(),
                new TableBucket(index.getIndexTableId(), bucket),
                key,
                index.getBucketCount(),
                maxCandidates);
        this.index = index;
    }

    @Override
    boolean isRetired(MetadataUpdater metadata) {
        try {
            metadata.getCachedIndexLeader(index, tableBucket().getBucket());
            return false;
        } catch (TableNotExistException retired) {
            return true;
        }
    }

    @Override
    int leaderFor(MetadataUpdater metadata) {
        return metadata.leaderForIndex(index, tableBucket().getBucket());
    }

    @Override
    boolean handleRoutingError(MetadataUpdater metadata, Exception error) {
        if (error instanceof TableNotExistException) {
            metadata.evictIndexMetadata(index.getIndexTableId());
        } else if (error instanceof InvalidMetadataException
                || error instanceof InvalidBucketRoutingException) {
            metadata.invalidateIndexRoutes(index.getIndexTableId());
        } else {
            return false;
        }
        return true;
    }
}
