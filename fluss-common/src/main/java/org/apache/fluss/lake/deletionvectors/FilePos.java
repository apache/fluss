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

package org.apache.fluss.lake.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.memory.MemorySegmentOutputView;

import java.io.IOException;
import java.util.Objects;

import static org.apache.fluss.utils.VarLengthUtils.readUnsignedVarLong;
import static org.apache.fluss.utils.VarLengthUtils.sizeOfUnsignedVarLong;
import static org.apache.fluss.utils.VarLengthUtils.writeUnsignedVarLong;

/**
 * The position of a row in a lake data file: the file's id and the row's position in it, both
 * non-negative. It is encoded as {@code varint(fileId) varint(rowPosition)}, unsigned LEB128,
 * usually 3 to 5 bytes.
 */
@Internal
public final class FilePos {

    /** The version of this encoding, recorded by the files that store encoded positions. */
    public static final int ENCODING_VERSION = 1;

    private final long fileId;
    private final long rowPosition;

    public FilePos(long fileId, long rowPosition) {
        this.fileId = fileId;
        this.rowPosition = rowPosition;
    }

    public long getFileId() {
        return fileId;
    }

    public long getRowPosition() {
        return rowPosition;
    }

    /** Encodes this position. */
    public byte[] encode() throws IOException {
        // The buffer has exactly the encoded size, so it is returned without a copy.
        MemorySegmentOutputView out =
                new MemorySegmentOutputView(
                        sizeOfUnsignedVarLong(fileId) + sizeOfUnsignedVarLong(rowPosition));
        writeUnsignedVarLong(fileId, out);
        writeUnsignedVarLong(rowPosition, out);
        return out.getSharedBuffer();
    }

    /** Decodes a position from the start of {@code bytes}. */
    public static FilePos decode(byte[] bytes) {
        return decode(bytes, 0);
    }

    /** Decodes a position from {@code bytes} at {@code offset}. */
    public static FilePos decode(byte[] bytes, int offset) {
        long fileId = readUnsignedVarLong(bytes, offset);
        long rowPosition = readUnsignedVarLong(bytes, offset + sizeOfUnsignedVarLong(fileId));
        return new FilePos(fileId, rowPosition);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        FilePos filePos = (FilePos) o;
        return fileId == filePos.fileId && rowPosition == filePos.rowPosition;
    }

    @Override
    public int hashCode() {
        return Objects.hash(fileId, rowPosition);
    }

    @Override
    public String toString() {
        return "FilePos{fileId=" + fileId + ", rowPosition=" + rowPosition + '}';
    }
}
