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

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** JSON serializer and deserializer for a bucket's recovery selection. */
@Internal
public final class RecoverySnapshotJsonSerde
        implements JsonSerializer<RecoverySnapshot>, JsonDeserializer<RecoverySnapshot> {

    public static final RecoverySnapshotJsonSerde INSTANCE = new RecoverySnapshotJsonSerde();

    private static final String VERSION_KEY = "version";
    private static final int VERSION = 1;
    private static final String SNAPSHOT_ID = "snapshot_id";

    private static final String SYNC_INDEX_SNAPSHOT_ID = "sync_index_snapshot_id";

    @Override
    public void serialize(RecoverySnapshot snapshot, JsonGenerator generator) throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, VERSION);
        generator.writeNumberField(SNAPSHOT_ID, snapshot.snapshotId());
        if (snapshot.snapshotIdForSIWReads() != null) {
            generator.writeNumberField(SYNC_INDEX_SNAPSHOT_ID, snapshot.snapshotIdForSIWReads());
        }
        generator.writeEndObject();
    }

    @Override
    public RecoverySnapshot deserialize(JsonNode node) {
        return new RecoverySnapshot(
                readLong(node, SNAPSHOT_ID),
                node.has(SYNC_INDEX_SNAPSHOT_ID) ? readLong(node, SYNC_INDEX_SNAPSHOT_ID) : null);
    }

    private static long readLong(JsonNode node, String field) {
        JsonNode value = node.get(field);
        checkArgument(
                value != null && value.isIntegralNumber() && value.canConvertToLong(),
                "Invalid recovery snapshot field %s.",
                field);
        return value.longValue();
    }
}
