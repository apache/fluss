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
import org.apache.fluss.metadata.kafka.partition.KafkaRecordEvalContext;
import org.apache.fluss.row.GenericRow;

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
    private final GenericRow row;

    KafkaPartitionRecordContext(
            GenericRow row, Record record, int partitionId, long ingestionTime) {
        this.row = row;
        this.record = record;
        this.partition = partitionId;
        this.ingestionTime = ingestionTime;
    }

    @Override
    public GenericRow row() {
        return row;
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
    public @Nullable String header(String name) {
        List<RecordHeader> headers = record.headers();
        for (int i = headers.size() - 1; i >= 0; i--) {
            RecordHeader header = headers.get(i);
            if (name.equals(header.name())) {
                byte[] bytes = header.value();
                return bytes == null ? null : decodeHeader(bytes, name);
            }
        }
        return null;
    }

    private static String decodeHeader(byte[] bytes, String name) {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new KafkaRecordEncodingException("Malformed UTF-8 in Kafka header " + name, e);
        }
    }
}
