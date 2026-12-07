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

package org.apache.fluss.kafka.transcode;

import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.Record;
import org.apache.fluss.kafka.backend.produce.KafkaProduceCommand.RecordHeader;
import org.apache.fluss.kafka.format.json.JsonKafkaFieldDecoder;
import org.apache.fluss.metadata.kafka.partition.KafkaRecordEvalContext;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Record-local inputs for the shared partition evaluators. */
@NotThreadSafe
final class KafkaPartitionRecordContext implements KafkaRecordEvalContext {
    private final Record record;
    private final int partition;
    private final long ingestionTime;
    private final @Nullable JsonNode valueRoot;
    private @Nullable JsonNode keyRoot;
    private @Nullable String keyString;
    private @Nullable String valueString;
    private @Nullable byte[] keyBytes;

    KafkaPartitionRecordContext(
            Record record, int partition, long ingestionTime, @Nullable JsonNode valueRoot) {
        this.record = record;
        this.partition = partition;
        this.ingestionTime = ingestionTime;
        this.valueRoot = valueRoot;
    }

    @Override
    public @Nullable Long timestamp() {
        return record.hasTimestamp() ? record.timestamp() : null;
    }

    @Override
    public int partition() {
        return partition;
    }

    @Override
    public long ingestionTime() {
        return ingestionTime;
    }

    @Override
    public @Nullable String valueString() {
        if (valueString == null) {
            valueString = decodeUtf8(record.value(), "value");
        }
        return valueString;
    }

    @Override
    public @Nullable String keyString() {
        if (keyString == null) {
            keyString = decodeUtf8(record.key(), "key");
        }
        return keyString;
    }

    @Override
    public @Nullable byte[] keyBytes() {
        if (keyBytes == null) {
            keyBytes = KafkaRowAssembler.copyBytes(record.key());
        }
        return keyBytes;
    }

    @Override
    public @Nullable Object valueJson(List<String> path) {
        return scalar(valueRoot, path);
    }

    @Override
    public @Nullable Object keyJson(List<String> path) {
        if (keyRoot == null) {
            keyRoot = JsonKafkaFieldDecoder.parseKey(record.key());
        }
        return scalar(keyRoot, path);
    }

    @Override
    public @Nullable String header(String name) {
        List<RecordHeader> headers = record.headers();
        for (int i = headers.size() - 1; i >= 0; i--) {
            RecordHeader header = headers.get(i);
            if (name.equals(header.name())) {
                byte[] bytes = header.value();
                return bytes == null ? null : decodeUtf8(ByteBuffer.wrap(bytes), "header " + name);
            }
        }
        return null;
    }

    private static @Nullable Object scalar(@Nullable JsonNode node, List<String> path) {
        for (String field : path) {
            if (node == null) {
                return null;
            }
            node = node.get(field);
        }
        if (node == null || node.isNull()) {
            return null;
        } else if (node.isTextual()) {
            return node.textValue();
        } else if (node.isNumber()) {
            return node.numberValue();
        } else if (node.isBoolean()) {
            return node.booleanValue();
        }
        throw new KafkaRecordEncodingException(
                "Expected a JSON scalar at $." + String.join(".", path));
    }

    private static @Nullable String decodeUtf8(@Nullable ByteBuffer bytes, String source) {
        if (bytes == null) {
            return null;
        }
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(bytes).toString();
        } catch (CharacterCodingException e) {
            throw new KafkaRecordEncodingException("Malformed UTF-8 in Kafka record " + source, e);
        }
    }
}
