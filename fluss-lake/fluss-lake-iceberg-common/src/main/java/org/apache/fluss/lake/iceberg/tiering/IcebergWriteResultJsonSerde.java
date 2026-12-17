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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.BucketDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifestJsonSerde;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.io.WriteResult;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.getArrayField;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.getField;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.readDataFiles;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.readDeleteFiles;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.readRewriteDataFileResult;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.readSpecs;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.writeContentFiles;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.writeRewriteDataFileResult;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.writeSpecs;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Json serializer and deserializer for {@link IcebergWriteResult}, used by versions 2 and 3 of
 * {@link IcebergWriteResultSerializer}.
 *
 * <p>The serialized format includes:
 *
 * <ul>
 *   <li>"specs": the partition specs of the table
 *   <li>"data_files": the data files of the {@link WriteResult}
 *   <li>"delete_files": the delete files of the {@link WriteResult}
 *   <li>"referenced_data_files": array of the locations of the data files referenced by the delete
 *       files
 *   <li>"rewritten_delete_files": the delete files rewritten by the {@link WriteResult}
 *   <li>"rewrite_result": the {@link RewriteDataFileResult}, or null if there is none
 *   <li>"staged_bucket": the staged index metadata or null (since version 3)
 * </ul>
 *
 * <p>Specs, files and rewrite results are written as described in {@link IcebergJsonSerdeUtils}.
 */
public class IcebergWriteResultJsonSerde
        implements JsonSerializer<IcebergWriteResult>, JsonDeserializer<IcebergWriteResult> {

    public static final IcebergWriteResultJsonSerde INSTANCE = new IcebergWriteResultJsonSerde();

    private static final String DATA_FILES_FIELD = "data_files";
    private static final String DELETE_FILES_FIELD = "delete_files";
    private static final String REFERENCED_DATA_FILES_FIELD = "referenced_data_files";
    private static final String REWRITTEN_DELETE_FILES_FIELD = "rewritten_delete_files";
    private static final String REWRITE_RESULT_FIELD = "rewrite_result";
    private static final String STAGED_BUCKET_FIELD = "staged_bucket";

    @Override
    public void serialize(IcebergWriteResult icebergWriteResult, JsonGenerator generator)
            throws IOException {
        Map<Integer, PartitionSpec> specs = icebergWriteResult.specs();
        if (specs == null) {
            throw new IOException(
                    "Cannot serialize an IcebergWriteResult without partition specs, "
                            + "it was restored from serializer version 1.");
        }
        WriteResult writeResult = icebergWriteResult.getWriteResult();

        generator.writeStartObject();
        writeSpecs(generator, specs);
        writeContentFiles(
                generator, DATA_FILES_FIELD, Arrays.asList(writeResult.dataFiles()), specs);
        writeContentFiles(
                generator, DELETE_FILES_FIELD, Arrays.asList(writeResult.deleteFiles()), specs);
        generator.writeArrayFieldStart(REFERENCED_DATA_FILES_FIELD);
        for (CharSequence referencedDataFile : writeResult.referencedDataFiles()) {
            generator.writeString(referencedDataFile.toString());
        }
        generator.writeEndArray();
        writeContentFiles(
                generator,
                REWRITTEN_DELETE_FILES_FIELD,
                Arrays.asList(writeResult.rewrittenDeleteFiles()),
                specs);

        RewriteDataFileResult rewriteDataFileResult = icebergWriteResult.rewriteDataFileResult();
        if (rewriteDataFileResult == null) {
            generator.writeNullField(REWRITE_RESULT_FIELD);
        } else {
            generator.writeFieldName(REWRITE_RESULT_FIELD);
            writeRewriteDataFileResult(generator, rewriteDataFileResult, specs);
        }
        StagedBucketDelta staged = icebergWriteResult.stagedBucket();
        if (staged == null) {
            generator.writeNullField(STAGED_BUCKET_FIELD);
        } else {
            writeStagedBucket(generator, staged);
        }
        generator.writeEndObject();
    }

    @Override
    public IcebergWriteResult deserialize(JsonNode node) {
        JsonNode staged = getField(node, STAGED_BUCKET_FIELD);
        return deserialize(node, staged.isNull() ? null : readStagedBucket(staged));
    }

    IcebergWriteResult deserializeV2(JsonNode node) {
        return deserialize(node, null);
    }

    private IcebergWriteResult deserialize(JsonNode node, @Nullable StagedBucketDelta staged) {
        Map<Integer, PartitionSpec> specs = readSpecs(node);

        List<CharSequence> referencedDataFiles = new ArrayList<>();
        for (JsonNode locationNode : getArrayField(node, REFERENCED_DATA_FILES_FIELD)) {
            checkArgument(
                    locationNode.isTextual(),
                    "Field %s must contain strings.",
                    REFERENCED_DATA_FILES_FIELD);
            referencedDataFiles.add(locationNode.asText());
        }
        WriteResult writeResult =
                WriteResult.builder()
                        .addDataFiles(readDataFiles(node, DATA_FILES_FIELD, specs))
                        .addDeleteFiles(readDeleteFiles(node, DELETE_FILES_FIELD, specs))
                        .addReferencedDataFiles(referencedDataFiles)
                        .addRewrittenDeleteFiles(
                                readDeleteFiles(node, REWRITTEN_DELETE_FILES_FIELD, specs))
                        .build();

        JsonNode rewriteNode = getField(node, REWRITE_RESULT_FIELD);
        RewriteDataFileResult rewriteDataFileResult =
                rewriteNode.isNull() ? null : readRewriteDataFileResult(rewriteNode, specs);
        return new IcebergWriteResult(writeResult, specs, rewriteDataFileResult, staged);
    }

    private static void writeStagedBucket(JsonGenerator generator, StagedBucketDelta staged)
            throws IOException {
        TableBucket bucket = staged.getBucket();
        generator.writeObjectFieldStart(STAGED_BUCKET_FIELD);
        generator.writeNumberField("table_id", bucket.getTableId());
        if (bucket.getPartitionId() == null) {
            generator.writeNullField("partition_id");
        } else {
            generator.writeNumberField("partition_id", bucket.getPartitionId());
        }
        generator.writeNumberField("base_snapshot_id", staged.getBaseSnapshotId());
        generator.writeNumberField("stage_id", staged.getStageId());
        generator.writeNumberField("format_version", staged.getFormatVersion());
        generator.writeFieldName("manifest");
        BucketDelta delta =
                new BucketDelta(staged.getSsts(), staged.getFiles(), staged.getRemovedFiles());
        RowPosPartitionManifestJsonSerde.INSTANCE.serialize(
                new RowPosPartitionManifest(Collections.singletonMap(bucket.getBucket(), delta)),
                generator);
        generator.writeEndObject();
    }

    private static StagedBucketDelta readStagedBucket(JsonNode node) {
        Map<Integer, BucketDelta> buckets =
                RowPosPartitionManifestJsonSerde.INSTANCE
                        .deserialize(getField(node, "manifest"))
                        .getBuckets();
        checkArgument(buckets.size() == 1, "Expected exactly one staged bucket.");
        Map.Entry<Integer, BucketDelta> entry = buckets.entrySet().iterator().next();
        BucketDelta delta = entry.getValue();
        TableBucket bucket =
                new TableBucket(
                        readLong(node, "table_id"),
                        getField(node, "partition_id").isNull()
                                ? null
                                : readLong(node, "partition_id"),
                        entry.getKey());
        return new StagedBucketDelta(
                bucket,
                readLong(node, "base_snapshot_id"),
                readLong(node, "stage_id"),
                Math.toIntExact(readLong(node, "format_version")),
                delta.getSsts(),
                delta.getAddedFiles(),
                delta.getRemovedFiles());
    }

    private static long readLong(JsonNode node, String field) {
        JsonNode value = getField(node, field);
        checkArgument(value.isIntegralNumber() && value.canConvertToLong(), "Invalid %s.", field);
        return value.longValue();
    }
}
