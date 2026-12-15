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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The JSON serde for {@link RecoveryManifest}. It refuses a manifest whose format version is newer
 * than this release reads; the caller that knows the path of the manifest names it.
 */
@Internal
public final class RecoveryManifestJsonSerde
        implements JsonSerializer<RecoveryManifest>, JsonDeserializer<RecoveryManifest> {

    public static final RecoveryManifestJsonSerde INSTANCE = new RecoveryManifestJsonSerde();

    private static final int VERSION = 1;
    // what the format version error calls the manifest
    private static final String SOURCE = "a position index recovery manifest";

    private static final String VERSION_KEY = "version";
    private static final String BASE_KEY = "base_snapshot_id";
    private static final String MAX_FILE_ID_KEY = "max_file_id";
    private static final String PARTITIONS_KEY = "partitions";
    private static final String PARTITION_KEY = "partition_id";
    private static final String BUCKETS_KEY = "buckets";

    private RecoveryManifestJsonSerde() {}

    @Override
    public void serialize(RecoveryManifest m, JsonGenerator generator) throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, VERSION);
        generator.writeNumberField(BASE_KEY, m.baseSnapshotId());
        generator.writeNumberField(MAX_FILE_ID_KEY, m.maxFileId());
        generator.writeArrayFieldStart(PARTITIONS_KEY);
        for (Map.Entry<Long, Set<Integer>> e : m.buckets().entrySet()) {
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
    public RecoveryManifest deserialize(JsonNode node) {
        int version = node.has(VERSION_KEY) ? node.get(VERSION_KEY).asInt() : -1;
        FormatVersions.check(SOURCE, version, VERSION);
        Map<Long, Set<Integer>> buckets = new TreeMap<>();
        for (JsonNode p : node.get(PARTITIONS_KEY)) {
            Set<Integer> ids = new TreeSet<>();
            for (JsonNode b : p.get(BUCKETS_KEY)) {
                ids.add(b.asInt());
            }
            buckets.put(p.get(PARTITION_KEY).asLong(), ids);
        }
        return new RecoveryManifest(
                node.get(BASE_KEY).asLong(), node.get(MAX_FILE_ID_KEY).asLong(), buckets);
    }
}
