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
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.lake.deletionvectors.index.IndexLayout.checkFileName;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** The JSON serde for {@link RetiredSsts}. */
@Internal
public final class RetiredSstsJsonSerde
        implements JsonSerializer<RetiredSsts>, JsonDeserializer<RetiredSsts> {

    public static final RetiredSstsJsonSerde INSTANCE = new RetiredSstsJsonSerde();

    private static final int VERSION = 1;

    private static final String VERSION_KEY = "version";
    private static final String TABLE_ID_KEY = "table_id";
    private static final String PARTITION_ID_KEY = "partition_id";
    private static final String BUCKET_ID_KEY = "bucket_id";
    private static final String SST_FILES_KEY = "sst_files";

    private RetiredSstsJsonSerde() {}

    @Override
    public void serialize(RetiredSsts retiredSsts, JsonGenerator generator) throws IOException {
        TableBucket bucket = retiredSsts.getBucket();
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, VERSION);
        generator.writeNumberField(TABLE_ID_KEY, bucket.getTableId());
        if (bucket.getPartitionId() != null) {
            generator.writeNumberField(PARTITION_ID_KEY, bucket.getPartitionId());
        }
        generator.writeNumberField(BUCKET_ID_KEY, bucket.getBucket());
        generator.writeArrayFieldStart(SST_FILES_KEY);
        for (String fileName : retiredSsts.getFileNames()) {
            generator.writeString(fileName);
        }
        generator.writeEndArray();
        generator.writeEndObject();
    }

    @Override
    public RetiredSsts deserialize(JsonNode node) {
        int version = node.path(VERSION_KEY).asInt(-1);
        checkArgument(version == VERSION, "Unsupported retirement record version: %s", version);
        checkArgument(
                node.path(SST_FILES_KEY).isArray(), "A retirement record must list its SSTs.");
        JsonNode partitionId = node.get(PARTITION_ID_KEY);
        TableBucket bucket =
                new TableBucket(
                        node.required(TABLE_ID_KEY).asLong(),
                        partitionId == null ? null : partitionId.asLong(),
                        node.required(BUCKET_ID_KEY).asInt());
        List<String> fileNames = new ArrayList<>();
        for (JsonNode fileName : node.get(SST_FILES_KEY)) {
            fileNames.add(checkFileName(fileName.asText()));
        }
        return new RetiredSsts(bucket, fileNames);
    }
}
