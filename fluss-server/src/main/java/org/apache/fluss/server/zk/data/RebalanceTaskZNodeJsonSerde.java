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

import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;

import static org.apache.fluss.server.zk.data.RebalanceTaskJsonSerde.CANCEL_REQUESTED;
import static org.apache.fluss.server.zk.data.RebalanceTaskJsonSerde.COMPLETED_AT_MS;
import static org.apache.fluss.server.zk.data.RebalanceTaskJsonSerde.REBALANCE_ID;
import static org.apache.fluss.server.zk.data.RebalanceTaskJsonSerde.REBALANCE_STATUS;
import static org.apache.fluss.server.zk.data.RebalanceTaskJsonSerde.STARTED_AT_MS;
import static org.apache.fluss.server.zk.data.RebalanceTaskJsonSerde.VERSION_KEY;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** JSON serde for inline and remote rebalance task znode formats. */
public final class RebalanceTaskZNodeJsonSerde
        implements JsonSerializer<RebalanceTaskZNodeData>,
                JsonDeserializer<RebalanceTaskZNodeData> {

    public static final RebalanceTaskZNodeJsonSerde INSTANCE = new RebalanceTaskZNodeJsonSerde();

    private static final String REBALANCE_TASK_PATH = "rebalance_task_path";
    private static final String CANCELED_BUCKET_BITMAP = "canceled_bucket_bitmap";

    private static final int REMOTE_VERSION = 4;

    @Override
    public void serialize(RebalanceTaskZNodeData data, JsonGenerator generator) throws IOException {
        if (data.isInline()) {
            RebalanceTaskJsonSerde.INSTANCE.serialize(data.getInlineTask(), generator);
            return;
        }

        RebalanceTaskHandle handle = data.getRemoteTaskHandle();
        generator.writeStartObject();
        generator.writeNumberField(VERSION_KEY, REMOTE_VERSION);
        generator.writeStringField(REBALANCE_ID, handle.getRebalanceId());
        generator.writeStringField(REBALANCE_TASK_PATH, handle.getTaskPath().toString());
        generator.writeNumberField(REBALANCE_STATUS, handle.getStatus().getCode());
        generator.writeBooleanField(CANCEL_REQUESTED, handle.isCancelRequested());
        generator.writeNumberField(STARTED_AT_MS, handle.getStartedAtMs());
        generator.writeNumberField(COMPLETED_AT_MS, handle.getCompletedAtMs());
        if (!handle.getCanceledBucketBitmap().isEmpty()) {
            generator.writeStringField(CANCELED_BUCKET_BITMAP, handle.getCanceledBucketBitmap());
        }
        generator.writeEndObject();
    }

    @Override
    public RebalanceTaskZNodeData deserialize(JsonNode node) {
        int version = requiredInt(node, VERSION_KEY);
        if (RebalanceTaskJsonSerde.supportsVersion(version)) {
            return RebalanceTaskZNodeData.inline(RebalanceTaskJsonSerde.INSTANCE.deserialize(node));
        }
        if (version == REMOTE_VERSION) {
            String rebalanceId = requiredText(node, REBALANCE_ID);
            FsPath taskPath = new FsPath(requiredText(node, REBALANCE_TASK_PATH));
            int statusCode = requiredInt(node, REBALANCE_STATUS);
            RebalanceStatus status = RebalanceStatus.of(statusCode);
            checkArgument(status != null, "Invalid %s: %s.", REBALANCE_STATUS, statusCode);
            return RebalanceTaskZNodeData.remote(
                    new RebalanceTaskHandle(
                            rebalanceId,
                            taskPath,
                            status,
                            node.path(CANCEL_REQUESTED).asBoolean(),
                            node.path(CANCELED_BUCKET_BITMAP).asText(""),
                            node.path(STARTED_AT_MS).asLong(-1L),
                            node.path(COMPLETED_AT_MS).asLong(-1L)));
        }
        throw new IllegalArgumentException("Unsupported rebalance task version: " + version);
    }

    private static int requiredInt(JsonNode node, String field) {
        JsonNode value = node.path(field);
        checkArgument(
                value.isIntegralNumber() && value.canConvertToInt(),
                "Expected an integer for %s.",
                field);
        return value.intValue();
    }

    private static String requiredText(JsonNode node, String field) {
        JsonNode value = node.path(field);
        checkArgument(
                value.isTextual() && !value.textValue().trim().isEmpty(),
                "Expected a non-empty string for %s.",
                field);
        return value.textValue();
    }
}
