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

import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** JSON codec for persisted index registrations. */
public final class IndexRegistrationJsonSerde
        implements JsonSerializer<IndexRegistration>, JsonDeserializer<IndexRegistration> {
    public static final IndexRegistrationJsonSerde INSTANCE = new IndexRegistrationJsonSerde();

    private IndexRegistrationJsonSerde() {}

    @Override
    public void serialize(IndexRegistration registration, JsonGenerator generator)
            throws IOException {
        generator.writeStartObject();
        generator.writeNumberField("main_table_id", registration.getMainTableId());
        generator.writeNumberField("index_table_id", registration.getIndexTableId());
        generator.writeNumberField("bucket_count", registration.getBucketCount());
        generator.writeObjectFieldStart("properties");
        for (Map.Entry<String, String> property : registration.getProperties().entrySet()) {
            generator.writeStringField(property.getKey(), property.getValue());
        }
        generator.writeEndObject();
        generator.writeStringField("remote_data_dir", registration.getRemoteDataDir());
        generator.writeEndObject();
    }

    @Override
    public IndexRegistration deserialize(JsonNode node) {
        JsonNode propertiesNode = node.path("properties");
        checkArgument(propertiesNode.isObject(), "Invalid index registration properties.");
        Map<String, String> properties = new HashMap<>();
        propertiesNode
                .fields()
                .forEachRemaining(
                        property -> {
                            checkArgument(
                                    property.getValue().isTextual(),
                                    "Invalid index property: %s",
                                    property.getKey());
                            properties.put(property.getKey(), property.getValue().textValue());
                        });
        JsonNode remoteDataDir = node.path("remote_data_dir");
        checkArgument(
                remoteDataDir.isMissingNode()
                        || remoteDataDir.isNull()
                        || remoteDataDir.isTextual(),
                "Invalid index registration remote_data_dir.");
        return new IndexRegistration(
                readLong(node, "main_table_id"),
                readLong(node, "index_table_id"),
                Math.toIntExact(readLong(node, "bucket_count")),
                properties,
                remoteDataDir.textValue());
    }

    private static long readLong(JsonNode node, String field) {
        JsonNode value = node.path(field);
        checkArgument(
                value.isIntegralNumber() && value.canConvertToLong(),
                "Invalid index registration field: %s",
                field);
        return value.longValue();
    }
}
