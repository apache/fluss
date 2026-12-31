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
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.RowPosCheckpointManifest.CheckpointFileEntry;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.deletionvectors.index.IndexLayout.checkFileName;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** The JSON serde for {@link RowPosCheckpointManifest}. */
@Internal
public final class RowPosCheckpointManifestJsonSerde
        implements JsonSerializer<RowPosCheckpointManifest>,
                JsonDeserializer<RowPosCheckpointManifest> {

    public static final RowPosCheckpointManifestJsonSerde INSTANCE =
            new RowPosCheckpointManifestJsonSerde();

    private static final int VERSION = 1;

    private static final String VERSION_KEY = "version";
    private static final String SST_VALUE_VERSION_KEY = "sst_value_version";
    private static final String CHECKPOINT_FILES_KEY = "checkpoint_files";
    private static final String LOCAL_NAME_KEY = "local_name";
    private static final String REMOTE_NAME_KEY = "remote_name";
    private static final String SIZE_KEY = "size";
    private static final String DATA_FILES_KEY = "data_files";
    private static final String FILE_ID_KEY = "file_id";
    private static final String NAME_KEY = "name";

    private RowPosCheckpointManifestJsonSerde() {}

    @Override
    public void serialize(RowPosCheckpointManifest manifest, JsonGenerator generator)
            throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, VERSION);
        generator.writeNumberField(SST_VALUE_VERSION_KEY, FilePos.ENCODING_VERSION);
        generator.writeArrayFieldStart(CHECKPOINT_FILES_KEY);
        for (CheckpointFileEntry file : manifest.getCheckpointFiles()) {
            generator.writeStartObject();
            generator.writeStringField(LOCAL_NAME_KEY, file.getLocalName());
            generator.writeStringField(REMOTE_NAME_KEY, file.getRemoteName());
            generator.writeNumberField(SIZE_KEY, file.getFileSize());
            generator.writeEndObject();
        }
        generator.writeEndArray();
        generator.writeArrayFieldStart(DATA_FILES_KEY);
        for (Map.Entry<Long, String> e : manifest.getDataFileNamesById().entrySet()) {
            generator.writeStartObject();
            generator.writeNumberField(FILE_ID_KEY, e.getKey());
            generator.writeStringField(NAME_KEY, e.getValue());
            generator.writeEndObject();
        }
        generator.writeEndArray();
        generator.writeEndObject();
    }

    @Override
    public RowPosCheckpointManifest deserialize(JsonNode node) {
        int version = node.path(VERSION_KEY).asInt(-1);
        checkArgument(
                version == VERSION, "Unsupported position index checkpoint version: %s", version);
        // RocksDB opens the SSTs as they are, so this release must decode their values.
        int sstValueVersion = node.path(SST_VALUE_VERSION_KEY).asInt(-1);
        checkArgument(
                sstValueVersion == FilePos.ENCODING_VERSION,
                "Unsupported position index SST value version: %s",
                sstValueVersion);
        // iterating a null node would read a malformed checkpoint as an empty index
        checkArgument(
                node.path(CHECKPOINT_FILES_KEY).isArray() && node.path(DATA_FILES_KEY).isArray(),
                "A position index checkpoint must list its own files and the data files.");
        List<CheckpointFileEntry> checkpointFiles = new ArrayList<>();
        for (JsonNode file : node.get(CHECKPOINT_FILES_KEY)) {
            checkpointFiles.add(
                    new CheckpointFileEntry(
                            checkFileName(file.get(LOCAL_NAME_KEY).asText()),
                            checkFileName(file.get(REMOTE_NAME_KEY).asText()),
                            file.get(SIZE_KEY).asLong()));
        }
        Map<Long, String> dataFileNamesById = new HashMap<>();
        for (JsonNode file : node.get(DATA_FILES_KEY)) {
            dataFileNamesById.put(file.get(FILE_ID_KEY).asLong(), file.get(NAME_KEY).asText());
        }
        return new RowPosCheckpointManifest(checkpointFiles, dataFileNamesById);
    }
}
