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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;

/** Json serializer and deserializer for {@link BucketSnapshot}. */
@Internal
public class BucketSnapshotJsonSerde
        implements JsonSerializer<BucketSnapshot>, JsonDeserializer<BucketSnapshot> {

    public static final BucketSnapshotJsonSerde INSTANCE = new BucketSnapshotJsonSerde();

    private static final String SNAPSHOT_ID = "snapshot_id";
    private static final String LOG_OFFSET = "log_offset";
    private static final String SYNC_INDEX_PUSHED_OFFSET = "sync_index_pushed_offset";
    private static final String SYNC_READABLE_SNAPSHOT_ID = "sync_readable_snapshot_id";
    private static final String SYNC_READER_START_OFFSET = "sync_reader_start_offset";
    private static final String METADATA_PATH = "metadata_path";

    private static final String VERSION_KEY = "version";
    private static final int VERSION = 1;

    @Override
    public BucketSnapshot deserialize(JsonNode node) {
        long snapshotId = node.get(SNAPSHOT_ID).asLong();
        long logOffset = node.get(LOG_OFFSET).asLong();
        String metadataPath = node.get(METADATA_PATH).asText();
        return new BucketSnapshot(
                snapshotId,
                logOffset,
                metadataPath,
                getOptionalLong(node, SYNC_INDEX_PUSHED_OFFSET),
                getOptionalLong(node, SYNC_READABLE_SNAPSHOT_ID),
                getOptionalLong(node, SYNC_READER_START_OFFSET));
    }

    private static Long getOptionalLong(JsonNode node, String field) {
        return node.has(field) ? node.get(field).asLong() : null;
    }

    @Override
    public void serialize(BucketSnapshot bucketSnapshot, JsonGenerator generator)
            throws IOException {
        generator.writeStartObject();

        // serialize data version.
        generator.writeNumberField(VERSION_KEY, VERSION);
        generator.writeNumberField(SNAPSHOT_ID, bucketSnapshot.getSnapshotId());
        generator.writeNumberField(LOG_OFFSET, bucketSnapshot.getLogOffset());
        generator.writeStringField(METADATA_PATH, bucketSnapshot.getMetadataPath());

        if (bucketSnapshot.getSyncIndexPushedOffset() != null) {
            generator.writeNumberField(
                    SYNC_INDEX_PUSHED_OFFSET, bucketSnapshot.getSyncIndexPushedOffset());
        }
        if (bucketSnapshot.getSyncReadableSnapshotId() != null) {
            generator.writeNumberField(
                    SYNC_READABLE_SNAPSHOT_ID, bucketSnapshot.getSyncReadableSnapshotId());
        }
        if (bucketSnapshot.getSyncReaderStartOffset() != null) {
            generator.writeNumberField(
                    SYNC_READER_START_OFFSET, bucketSnapshot.getSyncReaderStartOffset());
        }
        generator.writeEndObject();
    }
}
