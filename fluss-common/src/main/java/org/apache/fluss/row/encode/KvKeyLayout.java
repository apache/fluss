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

import javax.annotation.Nullable;

import java.util.Arrays;

/** Persisted key and WAL layout of a KV table. */
@Internal
public enum KvKeyLayout {
    PLAIN,
    NAMESPACED;

    public byte[] encode(KvNamespace namespace, byte[] key) {
        if (this == PLAIN) {
            if (namespace != KvNamespace.DATA) {
                throw new IllegalArgumentException("PLAIN layout only supports DATA");
            }
            return key;
        }
        byte[] encoded = new byte[key.length + 1];
        encoded[0] = namespace.id();
        System.arraycopy(key, 0, encoded, 1, key.length);
        return encoded;
    }

    /** Exclusive physical upper bound for DATA scans, or null for unbounded PLAIN keys. */
    @Nullable
    public byte[] dataUpperBound() {
        return this == NAMESPACED ? new byte[] {(byte) (KvNamespace.DATA.id() + 1)} : null;
    }

    /** Validates a DATA physical key or prefix at a query boundary. */
    public void validateDataKey(byte[] key) {
        if (this == NAMESPACED && (key.length == 0 || key[0] != KvNamespace.DATA.id())) {
            throw new InvalidRequestException("Queries must use an explicitly encoded DATA key");
        }
    }

    /** Returns the logical DATA key, preserving the input array for PLAIN layout. */
    public byte[] decodeDataKey(byte[] key) {
        validateDataKey(key);
        return this == PLAIN ? key : Arrays.copyOfRange(key, 1, key.length);
    }
}
