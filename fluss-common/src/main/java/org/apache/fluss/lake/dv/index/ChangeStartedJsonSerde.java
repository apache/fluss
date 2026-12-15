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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.lake.dv.FormatVersions;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;

import static org.apache.fluss.lake.dv.index.IndexLayout.CHANGE_VERSION;

/**
 * Serializes the start time of a change in its {@code _STARTED} marker. The marker's format version
 * is also the version of the change's SSTs until a manifest lists them.
 */
final class ChangeStartedJsonSerde implements JsonSerializer<Long>, JsonDeserializer<Long> {

    static final ChangeStartedJsonSerde INSTANCE = new ChangeStartedJsonSerde();

    private static final String VERSION_KEY = "version";
    private static final String START_TIME_KEY = "start_time";

    private ChangeStartedJsonSerde() {}

    @Override
    public void serialize(Long startTime, JsonGenerator generator) throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, CHANGE_VERSION);
        generator.writeNumberField(START_TIME_KEY, startTime);
        generator.writeEndObject();
    }

    @Override
    public Long deserialize(JsonNode node) {
        int version = node.has(VERSION_KEY) ? node.get(VERSION_KEY).asInt() : -1;
        FormatVersions.check("an index change's start marker", version, CHANGE_VERSION);
        return node.get(START_TIME_KEY).asLong();
    }
}
