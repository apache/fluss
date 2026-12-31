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
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** The JSON serde for {@link RowPosDeltaManifest}. */
@Internal
public final class RowPosDeltaManifestJsonSerde
        implements JsonSerializer<RowPosDeltaManifest>, JsonDeserializer<RowPosDeltaManifest> {

    public static final RowPosDeltaManifestJsonSerde INSTANCE = new RowPosDeltaManifestJsonSerde();

    private static final int VERSION = 1;

    private static final String VERSION_KEY = "version";
    private static final String BASE_KEY = "base_snapshot_id";
    private static final String MAX_FILE_ID_KEY = "max_file_id";
    private static final String PARTITIONS_KEY = "partitions";
    private static final String PARTITION_KEY = "partition_id";
    private static final String BUCKETS_KEY = "buckets";

    private RowPosDeltaManifestJsonSerde() {}

    @Override
    public void serialize(RowPosDeltaManifest manifest, JsonGenerator generator)
            throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, VERSION);
        generator.writeNumberField(BASE_KEY, manifest.getBaseSnapshotId());
        generator.writeNumberField(MAX_FILE_ID_KEY, manifest.getMaxFileId());
        generator.writeArrayFieldStart(PARTITIONS_KEY);
        for (Map.Entry<Long, Set<Integer>> e : manifest.getBuckets().entrySet()) {
            generator.writeStartObject();
            generator.writeNumberField(PARTITION_KEY, e.getKey());
            generator.writeArrayFieldStart(BUCKETS_KEY);
            for (int b : e.getValue()) {
                generator.writeNumber(b);
            }
            generator.writeEndArray();
            generator.writeEndObject();
        }
        generator.writeEndArray();
        generator.writeEndObject();
    }

    @Override
    public RowPosDeltaManifest deserialize(JsonNode node) {
        int version = node.path(VERSION_KEY).asInt(-1);
        checkArgument(
                version == VERSION,
                "Unsupported position index delta manifest version: %s",
                version);
        Map<Long, Set<Integer>> buckets = new TreeMap<>();
        for (JsonNode p : node.get(PARTITIONS_KEY)) {
            Set<Integer> ids = new TreeSet<>();
            for (JsonNode b : p.get(BUCKETS_KEY)) {
                ids.add(b.asInt());
            }
            buckets.put(p.get(PARTITION_KEY).asLong(), ids);
        }
        return new RowPosDeltaManifest(
                node.get(BASE_KEY).asLong(), node.get(MAX_FILE_ID_KEY).asLong(), buckets);
    }
}
