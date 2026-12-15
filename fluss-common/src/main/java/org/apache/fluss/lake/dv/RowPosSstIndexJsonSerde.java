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

package org.apache.fluss.lake.dv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * The JSON serde for {@link RowPosSstIndex}. It refuses a manifest whose format version, or the
 * version of whose SST values, is newer than this release reads; the caller that knows the path of
 * the manifest names it.
 */
@Internal
public final class RowPosSstIndexJsonSerde
        implements JsonSerializer<RowPosSstIndex>, JsonDeserializer<RowPosSstIndex> {

    public static final RowPosSstIndexJsonSerde INSTANCE = new RowPosSstIndexJsonSerde();

    private static final int VERSION = 1;
    // what the format version errors call the manifest
    private static final String SOURCE = "a position index manifest";

    private static final String VERSION_KEY = "version";
    private static final String SST_VALUE_VERSION_KEY = "sst_value_version";
    private static final String BUCKETS_KEY = "buckets";
    private static final String SST_FILES_KEY = "sst_files";
    private static final String ADDED_FILES_KEY = "added_files";
    private static final String FILE_ID_KEY = "file_id";
    private static final String REMOVED_FILES_KEY = "removed_files";
    private static final String NAME_KEY = "name";
    private static final String SIZE_KEY = "size";

    private RowPosSstIndexJsonSerde() {}

    @Override
    public void serialize(RowPosSstIndex index, JsonGenerator generator) throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, VERSION);
        generator.writeNumberField(SST_VALUE_VERSION_KEY, FilePos.ENCODING_VERSION);

        generator.writeObjectFieldStart(BUCKETS_KEY);
        for (int bucket : index.getBucketIds()) {
            generator.writeObjectFieldStart(String.valueOf(bucket));
            generator.writeArrayFieldStart(SST_FILES_KEY);
            for (RowPosSstIndex.SstFileEntry file : index.getFiles(bucket)) {
                generator.writeStartObject();
                generator.writeStringField(NAME_KEY, file.getFileName());
                generator.writeNumberField(SIZE_KEY, file.getFileSize());
                generator.writeEndObject();
            }
            generator.writeEndArray();
            generator.writeArrayFieldStart(ADDED_FILES_KEY);
            for (Map.Entry<Long, String> e : index.getAddedFiles(bucket).entrySet()) {
                generator.writeStartObject();
                generator.writeNumberField(FILE_ID_KEY, e.getKey());
                generator.writeStringField(NAME_KEY, e.getValue());
                generator.writeEndObject();
            }
            generator.writeEndArray();
            generator.writeArrayFieldStart(REMOVED_FILES_KEY);
            for (String f : index.getRemovedFiles(bucket)) {
                generator.writeString(f);
            }
            generator.writeEndArray();
            generator.writeEndObject();
        }
        generator.writeEndObject();

        generator.writeEndObject();
    }

    @Override
    public RowPosSstIndex deserialize(JsonNode node) {
        Map<Integer, List<RowPosSstIndex.SstFileEntry>> bucketFiles = new HashMap<>();
        Map<Integer, Map<Long, String>> addedFiles = new HashMap<>();
        Map<Integer, List<String>> removedFiles = new HashMap<>();
        int version = node.has(VERSION_KEY) ? node.get(VERSION_KEY).asInt() : -1;
        FormatVersions.check(SOURCE, version, VERSION);
        // SSTs are ingested without being rewritten, so this release must be able to decode
        // their values.
        int sstValueVersion =
                node.has(SST_VALUE_VERSION_KEY) ? node.get(SST_VALUE_VERSION_KEY).asInt() : -1;
        FormatVersions.check(
                "the SST values of " + SOURCE, sstValueVersion, FilePos.ENCODING_VERSION);
        JsonNode bucketsNode = node.get(BUCKETS_KEY);
        if (bucketsNode != null) {
            Iterator<String> fieldNames = bucketsNode.fieldNames();
            while (fieldNames.hasNext()) {
                String bucketIdStr = fieldNames.next();
                int bucketId = Integer.parseInt(bucketIdStr);
                JsonNode bucketNode = bucketsNode.get(bucketIdStr);
                JsonNode filesNode = bucketNode.get(SST_FILES_KEY);
                List<RowPosSstIndex.SstFileEntry> files = new ArrayList<>();
                if (filesNode != null) {
                    for (JsonNode fileNode : filesNode) {
                        String name = fileNode.get(NAME_KEY).asText();
                        long size = fileNode.get(SIZE_KEY).asLong();
                        files.add(new RowPosSstIndex.SstFileEntry(name, size));
                    }
                }
                bucketFiles.put(bucketId, files);
                JsonNode addedNode = bucketNode.get(ADDED_FILES_KEY);
                if (addedNode != null) {
                    Map<Long, String> added = new HashMap<>();
                    for (JsonNode e : addedNode) {
                        added.put(e.get(FILE_ID_KEY).asLong(), e.get(NAME_KEY).asText());
                    }
                    addedFiles.put(bucketId, added);
                }
                JsonNode removedNode = bucketNode.get(REMOVED_FILES_KEY);
                if (removedNode != null) {
                    List<String> removed = new ArrayList<>();
                    for (JsonNode e : removedNode) {
                        removed.add(e.asText());
                    }
                    removedFiles.put(bucketId, removed);
                }
            }
        }
        return RowPosSstIndex.manifest(bucketFiles, addedFiles, removedFiles);
    }
}
