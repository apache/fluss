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

package org.apache.fluss.utils;

import org.apache.fluss.annotation.Internal;

import java.nio.ByteBuffer;

/** Utils for bytes. */
@Internal
public final class BytesUtils {
    private BytesUtils() {}

    /**
     * Read the given byte buffer from its current position to its limit into a byte array.
     *
     * @param buffer The buffer to read from
     */
    public static byte[] toArray(ByteBuffer buffer) {
        return toArray(buffer, 0, buffer.remaining());
    }

    /**
     * Read a byte array from the given offset and size in the buffer.
     *
     * @param buffer The buffer to read from
     * @param offset The offset relative to the current position of the buffer
     * @param size The number of bytes to read into the array
     */
    public static byte[] toArray(ByteBuffer buffer, int offset, int size) {
        byte[] dest = new byte[size];
        copyTo(buffer, offset, dest, 0, size);
        return dest;
    }

    /**
     * Copies the remaining bytes from the buffer into {@code dest} starting at {@code destOffset},
     * without changing the buffer's position or limit.
     */
    public static void copyTo(ByteBuffer buffer, byte[] dest, int destOffset) {
        copyTo(buffer, 0, dest, destOffset, buffer.remaining());
    }

    private static void copyTo(
            ByteBuffer buffer, int srcOffset, byte[] dest, int destOffset, int size) {
        if (buffer.hasArray()) {
            System.arraycopy(
                    buffer.array(),
                    buffer.position() + buffer.arrayOffset() + srcOffset,
                    dest,
                    destOffset,
                    size);
        } else {
            ByteBuffer duplicate = buffer.duplicate();
            duplicate.position(duplicate.position() + srcOffset);
            duplicate.get(dest, destOffset, size);
        }
    }
}
