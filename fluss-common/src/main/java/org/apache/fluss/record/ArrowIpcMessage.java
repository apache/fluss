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

package org.apache.fluss.record;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.Message;
import org.apache.fluss.shaded.arrow.org.apache.arrow.flatbuf.MessageHeader;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.types.pojo.Schema;
import org.apache.fluss.utils.FileUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Decoded IPC metadata, bounded by the enclosing Fluss batch and reusable by its decoder. */
@Internal
public final class ArrowIpcMessage {
    final Message message;
    @Nullable final Schema schema;
    final int length;

    private ArrowIpcMessage(Message message, @Nullable Schema schema, int length) {
        this.message = message;
        this.schema = schema;
        this.length = length;
    }

    /** Returns the embedded schema, or null for an ordinary RecordBatch. */
    @Nullable
    public Schema getSchema() {
        return schema;
    }

    /** Returns the size of the IPC prefix and metadata, excluding the message body. */
    public int getLength() {
        return length;
    }

    /** Reads the first IPC message metadata without reading outside the supplied batch. */
    public static ArrowIpcMessage read(MemorySegment segment, int offset, int length) {
        ByteBuffer input = segment.wrap(offset, length).slice().order(ByteOrder.LITTLE_ENDIAN);
        checkArgument(input.remaining() >= Integer.BYTES, "Truncated Arrow IPC prefix.");
        int metadataLength = input.getInt();
        if (metadataLength == MessageSerializer.IPC_CONTINUATION_TOKEN) {
            checkArgument(input.remaining() >= Integer.BYTES, "Truncated Arrow IPC prefix.");
            metadataLength = input.getInt();
        }
        checkMetadataLength(metadataLength, input.remaining());
        int prefixLength = input.position();
        ByteBuffer metadata = input.slice();
        metadata.limit(metadataLength);
        return decode(metadata, prefixLength + metadataLength, length);
    }

    /** Reads only IPC metadata, without changing the file channel position. */
    public static ArrowIpcMessage read(FileChannel channel, long offset, int length) {
        try {
            checkArgument(
                    offset >= 0 && length >= Integer.BYTES && offset <= channel.size() - length,
                    "Invalid Arrow file range.");
            ByteBuffer prefix = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
            FileUtils.readFullyOrFail(channel, prefix, offset, "Arrow IPC prefix");
            int metadataLength = prefix.getInt(0);
            int prefixLength = Integer.BYTES;
            if (metadataLength == MessageSerializer.IPC_CONTINUATION_TOKEN) {
                prefixLength += Integer.BYTES;
                checkArgument(length >= prefixLength, "Truncated Arrow IPC prefix.");
                prefix.clear();
                FileUtils.readFullyOrFail(
                        channel, prefix, offset + Integer.BYTES, "Arrow metadata length");
                metadataLength = prefix.getInt(0);
            }
            checkMetadataLength(metadataLength, length - prefixLength);
            ByteBuffer metadata = ByteBuffer.allocate(metadataLength);
            FileUtils.readFullyOrFail(channel, metadata, offset + prefixLength, "Arrow metadata");
            metadata.flip();
            return decode(metadata, prefixLength + metadataLength, length);
        } catch (IOException e) {
            throw new FlussRuntimeException("Failed to read Arrow IPC metadata.", e);
        }
    }

    private static void checkMetadataLength(int length, int remaining) {
        checkArgument(
                length > 0 && length <= remaining, "Invalid Arrow metadata length: %s.", length);
    }

    private static ArrowIpcMessage decode(ByteBuffer metadata, int consumed, int total) {
        Message message = Message.getRootAsMessage(metadata);
        if (message.headerType() == MessageHeader.RecordBatch) {
            return new ArrowIpcMessage(message, null, consumed);
        }
        checkArgument(
                message.headerType() == MessageHeader.Schema && message.bodyLength() == 0,
                "Expected Arrow schema or record batch.");
        checkArgument(consumed < total, "Missing record batch after Arrow schema.");
        return new ArrowIpcMessage(message, MessageSerializer.deserializeSchema(message), consumed);
    }
}
