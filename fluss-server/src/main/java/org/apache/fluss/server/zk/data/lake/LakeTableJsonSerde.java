/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.zk.data.lake;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Json serializer and deserializer for {@link LakeTable}.
 *
 * <p>This serde supports two storage format versions:
 *
 * <ul>
 *   <li>Version 1 (legacy): ZK node contains full {@link LakeTableSnapshot} data. During
 *       deserialization, it uses {@link LakeTableSnapshotLegacyJsonSerde} to deserialize and wraps
 *       the result in a {@link LakeTable}.
 *   <li>Version 2 (current): ZK node contains only the lake table snapshot file paths. The actual
 *       snapshot data is stored in a remote file pointed by the lake table snapshot file path.
 * </ul>
 *
 * <p>A snapshot of a table with deletion vectors also has an {@code index} object with its own
 * version. It holds the manifest of the position index delta that leads to the snapshot, and the
 * snapshot the delta applies to; the delta's largest file id is kept only in its manifest. A reader
 * refuses an unknown version and ignores unknown fields, so a later release can add optional fields
 * without a new version.
 */
public class LakeTableJsonSerde implements JsonSerializer<LakeTable>, JsonDeserializer<LakeTable> {

    public static final LakeTableJsonSerde INSTANCE = new LakeTableJsonSerde();

    private static final String VERSION_KEY = "version";
    private static final String LAKE_SNAPSHOTS = "lake_snapshots";

    private static final String SNAPSHOT_ID_KEY = "snapshot_id";
    private static final String TIERED_OFFSETS_KEY = "tiered_offsets";
    private static final String READABLE_OFFSETS_KEY = "readable_offsets";
    private static final String INDEX_KEY = "index";
    private static final String INDEX_VERSION_KEY = "version";
    private static final String INDEX_MANIFEST_KEY = "manifest";
    private static final String INDEX_BASE_KEY = "base_snapshot_id";
    private static final int INDEX_VERSION = 1;

    private static final int VERSION_1 = 1;
    private static final int VERSION_2 = 2;
    private static final int CURRENT_VERSION = VERSION_2;

    @Override
    public void serialize(LakeTable lakeTable, JsonGenerator generator) throws IOException {
        // if lake table snapshot metadata is null, it must be version 1
        if (lakeTable.getLakeSnapshotMetadatas() == null) {
            serializeV1(lakeTable, generator);
        } else {
            serializeV2(lakeTable, generator);
        }
    }

    private void serializeV1(LakeTable lakeTable, JsonGenerator generator) throws IOException {
        // Version 1: ZK node contains full snapshot data, use LakeTableSnapshotJsonSerde
        LakeTableSnapshotLegacyJsonSerde.INSTANCE.serialize(
                lakeTable.getOrReadLatestTableSnapshot(), generator);
    }

    private void serializeV2(LakeTable lakeTable, JsonGenerator generator) throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, CURRENT_VERSION);

        generator.writeArrayFieldStart(LAKE_SNAPSHOTS);
        for (LakeTable.LakeSnapshotMetadata lakeSnapshotMetadata :
                checkNotNull(lakeTable.getLakeSnapshotMetadatas())) {
            generator.writeStartObject();

            generator.writeNumberField(SNAPSHOT_ID_KEY, lakeSnapshotMetadata.getSnapshotId());
            generator.writeStringField(
                    TIERED_OFFSETS_KEY, lakeSnapshotMetadata.getTieredOffsetsFilePath().toString());
            if (lakeSnapshotMetadata.getReadableOffsetsFilePath() != null) {
                generator.writeStringField(
                        READABLE_OFFSETS_KEY,
                        lakeSnapshotMetadata.getReadableOffsetsFilePath().toString());
            }
            String indexManifest = lakeSnapshotMetadata.getIndexManifest();
            if (indexManifest != null) {
                generator.writeObjectFieldStart(INDEX_KEY);
                generator.writeNumberField(INDEX_VERSION_KEY, INDEX_VERSION);
                generator.writeStringField(INDEX_MANIFEST_KEY, indexManifest);
                generator.writeNumberField(
                        INDEX_BASE_KEY, lakeSnapshotMetadata.getIndexBaseSnapshotId());
                generator.writeEndObject();
            }
            generator.writeEndObject();
        }
        generator.writeEndArray();

        generator.writeEndObject();
    }

    @Override
    public LakeTable deserialize(JsonNode node) {
        int version = node.get(VERSION_KEY).asInt();
        if (version == VERSION_1) {
            return deserializeV1(node);
        } else if (version == VERSION_2) {
            return deserializeV2(node);
        } else {
            throw new IllegalArgumentException("Unsupported version: " + version);
        }
    }

    private LakeTable deserializeV1(JsonNode node) {
        // Version 1: ZK node contains full snapshot data, use LakeTableSnapshotJsonSerde
        LakeTableSnapshot snapshot = LakeTableSnapshotLegacyJsonSerde.INSTANCE.deserialize(node);
        return new LakeTable(snapshot);
    }

    private LakeTable deserializeV2(JsonNode node) {
        // Version 2: ZK node contains lake snapshot file paths
        JsonNode lakeSnapshotsNode = node.get(LAKE_SNAPSHOTS);
        if (lakeSnapshotsNode == null || !lakeSnapshotsNode.isArray()) {
            throw new IllegalArgumentException("Invalid lake_snapshots field in version 2 format");
        }

        List<LakeTable.LakeSnapshotMetadata> lakeSnapshotMetadatas = new ArrayList<>();
        Iterator<JsonNode> elements = lakeSnapshotsNode.elements();
        while (elements.hasNext()) {
            JsonNode snapshotNode = elements.next();
            long snapshotId = snapshotNode.get(SNAPSHOT_ID_KEY).asLong();
            String tieredOffsetsPath = snapshotNode.get(TIERED_OFFSETS_KEY).asText();
            JsonNode readableOffsetsNode = snapshotNode.get(READABLE_OFFSETS_KEY);
            FsPath readableOffsetsPath =
                    readableOffsetsNode != null ? new FsPath(readableOffsetsNode.asText()) : null;

            JsonNode index = snapshotNode.get(INDEX_KEY);
            if (index != null) {
                checkIndexVersion(snapshotId, index);
            }
            LakeTable.LakeSnapshotMetadata metadata =
                    new LakeTable.LakeSnapshotMetadata(
                            snapshotId,
                            new FsPath(tieredOffsetsPath),
                            readableOffsetsPath,
                            index == null ? null : index.get(INDEX_MANIFEST_KEY).asText(),
                            index == null
                                    ? LakeIndexRegistration.EMPTY_LAKE
                                    : index.get(INDEX_BASE_KEY).asLong());
            lakeSnapshotMetadatas.add(metadata);
        }
        return new LakeTable(lakeSnapshotMetadatas);
    }

    private static void checkIndexVersion(long snapshotId, JsonNode node) {
        int version = node.has(INDEX_VERSION_KEY) ? node.get(INDEX_VERSION_KEY).asInt() : -1;
        checkArgument(
                version >= 1 && version <= INDEX_VERSION,
                "Cannot read the position index registration of lake snapshot %s: its format"
                        + " version %s is unknown; this Fluss version reads format versions up to"
                        + " %s.",
                snapshotId,
                version,
                INDEX_VERSION);
    }
}
