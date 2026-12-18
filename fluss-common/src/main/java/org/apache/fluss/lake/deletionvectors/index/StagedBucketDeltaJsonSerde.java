/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.BucketDelta;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** JSON serde for a bucket staged by a lake writer. */
@Internal
public final class StagedBucketDeltaJsonSerde
        implements JsonSerializer<StagedBucketDelta>, JsonDeserializer<StagedBucketDelta> {

    public static final StagedBucketDeltaJsonSerde INSTANCE = new StagedBucketDeltaJsonSerde();

    private static final String TABLE_ID_KEY = "table_id";
    private static final String PARTITION_ID_KEY = "partition_id";
    private static final String BASE_SNAPSHOT_ID_KEY = "base_snapshot_id";
    private static final String STAGE_ID_KEY = "stage_id";
    private static final String FORMAT_VERSION_KEY = "format_version";
    private static final String MANIFEST_KEY = "manifest";

    private StagedBucketDeltaJsonSerde() {}

    @Override
    public void serialize(StagedBucketDelta staged, JsonGenerator generator) throws IOException {
        TableBucket bucket = staged.getBucket();
        generator.writeStartObject();
        generator.writeNumberField(TABLE_ID_KEY, bucket.getTableId());
        if (bucket.getPartitionId() == null) {
            generator.writeNullField(PARTITION_ID_KEY);
        } else {
            generator.writeNumberField(PARTITION_ID_KEY, bucket.getPartitionId());
        }
        generator.writeNumberField(BASE_SNAPSHOT_ID_KEY, staged.getBaseSnapshotId());
        generator.writeNumberField(STAGE_ID_KEY, staged.getStageId());
        generator.writeNumberField(FORMAT_VERSION_KEY, staged.getFormatVersion());
        generator.writeFieldName(MANIFEST_KEY);
        BucketDelta delta =
                new BucketDelta(staged.getSsts(), staged.getFiles(), staged.getRemovedFiles());
        RowPosPartitionManifestJsonSerde.INSTANCE.serialize(
                new RowPosPartitionManifest(Collections.singletonMap(bucket.getBucket(), delta)),
                generator);
        generator.writeEndObject();
    }

    @Override
    public StagedBucketDelta deserialize(JsonNode node) {
        Map<Integer, BucketDelta> buckets =
                RowPosPartitionManifestJsonSerde.INSTANCE
                        .deserialize(node.required(MANIFEST_KEY))
                        .getBuckets();
        checkArgument(buckets.size() == 1, "Expected exactly one staged bucket.");
        Map.Entry<Integer, BucketDelta> entry = buckets.entrySet().iterator().next();
        BucketDelta delta = entry.getValue();
        TableBucket bucket =
                new TableBucket(
                        readLong(node, TABLE_ID_KEY),
                        node.required(PARTITION_ID_KEY).isNull()
                                ? null
                                : readLong(node, PARTITION_ID_KEY),
                        entry.getKey());
        return new StagedBucketDelta(
                bucket,
                readLong(node, BASE_SNAPSHOT_ID_KEY),
                readLong(node, STAGE_ID_KEY),
                Math.toIntExact(readLong(node, FORMAT_VERSION_KEY)),
                delta.getSsts(),
                delta.getAddedFiles(),
                delta.getRemovedFiles());
    }

    private static long readLong(JsonNode node, String field) {
        JsonNode value = node.required(field);
        checkArgument(value.isIntegralNumber() && value.canConvertToLong(), "Invalid %s.", field);
        return value.longValue();
    }
}
