/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.source;

import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ScanTaskParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.getArrayField;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.getField;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Json serializer and deserializer for {@link IcebergSplit}, used by version 2 of {@link
 * IcebergSplitSerializer}.
 *
 * <p>The serialized format includes:
 *
 * <ul>
 *   <li>"bucket": the Fluss bucket, -1 if the table is not bucketed
 *   <li>"partition": array of the Fluss partition values, each a string or null; null if the
 *       partition is null
 *   <li>"file_scan_task": the file scan task, written by Iceberg's {@link ScanTaskParser}
 * </ul>
 *
 * <p>For example: {@code {"bucket": 2, "partition": ["2026-10-15"], "file_scan_task": {"task-type":
 * "file-scan-task", ...}}}. The task is parsed case-sensitively, which matches {@link
 * IcebergSplitPlanner}.
 */
public class IcebergSplitJsonSerde
        implements JsonSerializer<IcebergSplit>, JsonDeserializer<IcebergSplit> {

    public static final IcebergSplitJsonSerde INSTANCE = new IcebergSplitJsonSerde();

    private static final String BUCKET_FIELD = "bucket";
    private static final String PARTITION_FIELD = "partition";
    private static final String FILE_SCAN_TASK_FIELD = "file_scan_task";
    private static final String FILE_SCAN_TASKS_FIELD = "file_scan_tasks";

    private static final boolean CASE_SENSITIVE = true;

    @Override
    public void serialize(IcebergSplit split, JsonGenerator generator) throws IOException {
        generator.writeStartObject();
        generator.writeNumberField(BUCKET_FIELD, split.bucket());

        List<String> partition = split.partition();
        if (partition == null) {
            generator.writeNullField(PARTITION_FIELD);
        } else {
            generator.writeArrayFieldStart(PARTITION_FIELD);
            for (String value : partition) {
                generator.writeString(value);
            }
            generator.writeEndArray();
        }

        generator.writeArrayFieldStart(FILE_SCAN_TASKS_FIELD);
        for (FileScanTask task : split.fileScanTasks()) {
            generator.writeRawValue(ScanTaskParser.toJson(task));
        }
        generator.writeEndArray();
        generator.writeEndObject();
    }

    @Override
    public IcebergSplit deserialize(JsonNode node) {
        int bucket = readBucket(node);
        List<String> partition = readPartition(node);
        JsonNode tasksNode = getArrayField(node, FILE_SCAN_TASKS_FIELD);
        List<FileScanTask> fileScanTasks = new ArrayList<>(tasksNode.size());
        for (JsonNode taskNode : tasksNode) {
            fileScanTasks.add(ScanTaskParser.fromJson(taskNode.toString(), CASE_SENSITIVE));
        }
        return new IcebergSplit(fileScanTasks, bucket, partition);
    }

    /** Deserializes a version 2 {@link IcebergSplit} with a single {@code file_scan_task}. */
    public IcebergSplit deserializeV2(JsonNode node) {
        int bucket = readBucket(node);
        List<String> partition = readPartition(node);
        FileScanTask fileScanTask =
                ScanTaskParser.fromJson(
                        getField(node, FILE_SCAN_TASK_FIELD).toString(), CASE_SENSITIVE);
        return new IcebergSplit(Collections.singletonList(fileScanTask), bucket, partition);
    }

    private static int readBucket(JsonNode node) {
        JsonNode bucketNode = getField(node, BUCKET_FIELD);
        checkArgument(bucketNode.isInt(), "Field %s must be an integer.", BUCKET_FIELD);
        return bucketNode.intValue();
    }

    private static List<String> readPartition(JsonNode node) {
        JsonNode partitionNode = getField(node, PARTITION_FIELD);
        if (partitionNode.isNull()) {
            return null;
        }
        checkArgument(partitionNode.isArray(), "Field %s must be an array.", PARTITION_FIELD);
        List<String> partition = new ArrayList<>(partitionNode.size());
        for (JsonNode valueNode : partitionNode) {
            checkArgument(
                    valueNode.isNull() || valueNode.isTextual(),
                    "Field %s must contain strings.",
                    PARTITION_FIELD);
            partition.add(valueNode.isNull() ? null : valueNode.asText());
        }
        return partition;
    }
}
