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

package org.apache.fluss.row.encode;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.utils.BytesUtils;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Persisted key and WAL layout of a KV table. */
@Internal
public enum KvKeyLayout {
    PLAIN {
        @Override
        public byte[] encode(KvNamespace namespace, byte[] logicalKey) {
            requireDataNamespace(namespace);
            return logicalKey;
        }

        @Override
        public byte[] encode(KvNamespace namespace, ByteBuffer logicalKey) {
            requireDataNamespace(namespace);
            return BytesUtils.toArray(logicalKey);
        }

        @Nullable
        @Override
        public byte[] dataUpperBound() {
            return null;
        }

        @Override
        public void validateDataKey(byte[] physicalKey) {}

        @Override
        public byte[] dataPrefix() {
            return EMPTY_BYTES;
        }

        @Override
        public int dataKeyOffset(byte[] physicalKey) {
            return 0;
        }

        @Override
        public byte[] decodeDataKey(byte[] physicalKey) {
            return physicalKey;
        }
    },
    NAMESPACED {
        @Override
        public byte[] encode(KvNamespace namespace, byte[] logicalKey) {
            byte[] encoded = new byte[logicalKey.length + 1];
            encoded[0] = checkNotNull(namespace).id();
            System.arraycopy(logicalKey, 0, encoded, 1, logicalKey.length);
            return encoded;
        }

        @Override
        public byte[] encode(KvNamespace namespace, ByteBuffer logicalKey) {
            byte[] encoded = new byte[logicalKey.remaining() + 1];
            encoded[0] = checkNotNull(namespace).id();
            BytesUtils.copyTo(logicalKey, encoded, 1);
            return encoded;
        }

        @Override
        public byte[] dataUpperBound() {
            return new byte[] {(byte) (KvNamespace.DATA.id() + 1)};
        }

        @Override
        public byte[] dataPrefix() {
            return new byte[] {KvNamespace.DATA.id()};
        }

        @Override
        public int dataKeyOffset(byte[] physicalKey) {
            validateDataKey(physicalKey);
            return 1;
        }

        @Override
        public void validateDataKey(byte[] physicalKey) {
            if (physicalKey.length == 0 || physicalKey[0] != KvNamespace.DATA.id()) {
                throw new InvalidRequestException(
                        "Queries must use an explicitly encoded DATA key");
            }
        }

        @Override
        public byte[] decodeDataKey(byte[] physicalKey) {
            validateDataKey(physicalKey);
            return Arrays.copyOfRange(physicalKey, 1, physicalKey.length);
        }
    };

    private static final byte[] EMPTY_BYTES = new byte[0];

    /** Physical prefix shared by all DATA keys. */
    public abstract byte[] dataPrefix();

    /** Validates a physical DATA key and returns the start of its logical key. */
    public abstract int dataKeyOffset(byte[] physicalKey);

    /** Encodes a logical key, reusing the input array for the PLAIN layout. */
    public abstract byte[] encode(KvNamespace namespace, byte[] logicalKey);

    /** Encodes the remaining bytes of a logical key without changing its position or limit. */
    public abstract byte[] encode(KvNamespace namespace, ByteBuffer logicalKey);

    /** Exclusive physical upper bound for DATA scans, or null for unbounded PLAIN keys. */
    @Nullable
    public abstract byte[] dataUpperBound();

    /** Validates a DATA physical key or prefix at a query boundary. */
    public abstract void validateDataKey(byte[] physicalKey);

    /** Returns the logical DATA key, preserving the input array for PLAIN layout. */
    public abstract byte[] decodeDataKey(byte[] physicalKey);

    private static void requireDataNamespace(KvNamespace namespace) {
        if (checkNotNull(namespace) != KvNamespace.DATA) {
            throw new IllegalArgumentException("PLAIN layout only supports DATA");
        }
    }
}
