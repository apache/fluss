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

package org.apache.fluss.server.zk.data.lake;

import org.apache.fluss.lake.deletionvectors.index.LakeIndexRegistration;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Json serializer and deserializer for the {@link LakeIndexRegistration} of a lake snapshot in
 * {@link LakeTableJsonSerde}.
 *
 * <p>It has its own version. A reader refuses an unknown version and ignores unknown fields, so a
 * later release can add optional fields without a new version.
 */
public class LakeIndexRegistrationJsonSerde
        implements JsonSerializer<LakeIndexRegistration>, JsonDeserializer<LakeIndexRegistration> {

    public static final LakeIndexRegistrationJsonSerde INSTANCE =
            new LakeIndexRegistrationJsonSerde();

    private static final String VERSION_KEY = "version";
    private static final String MANIFEST_KEY = "manifest";
    private static final String BASE_SNAPSHOT_ID_KEY = "base_snapshot_id";
    private static final String MAX_FILE_ID_KEY = "max_file_id";

    private static final int VERSION_1 = 1;
    private static final int CURRENT_VERSION = VERSION_1;

    @Override
    public void serialize(LakeIndexRegistration registration, JsonGenerator generator)
            throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, CURRENT_VERSION);
        generator.writeStringField(MANIFEST_KEY, registration.getManifest());
        generator.writeNumberField(BASE_SNAPSHOT_ID_KEY, registration.getBaseSnapshotId());
        generator.writeNumberField(MAX_FILE_ID_KEY, registration.getMaxFileId());
        generator.writeEndObject();
    }

    @Override
    public LakeIndexRegistration deserialize(JsonNode node) {
        int version = node.has(VERSION_KEY) ? node.get(VERSION_KEY).asInt() : -1;
        checkArgument(
                version >= VERSION_1 && version <= CURRENT_VERSION,
                "Cannot read a position index registration: its format version %s is unknown;"
                        + " this Fluss version reads format versions up to %s.",
                version,
                CURRENT_VERSION);
        return new LakeIndexRegistration(
                node.get(MANIFEST_KEY).asText(),
                node.get(BASE_SNAPSHOT_ID_KEY).asLong(),
                node.get(MAX_FILE_ID_KEY).asLong());
    }
}
