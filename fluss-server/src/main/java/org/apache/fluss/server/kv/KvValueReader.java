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

package org.apache.fluss.server.kv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.encode.KeyExcludedValueCodec;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.utils.ByteArraySlice;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Converts stored KV entries to complete logical rows for one read session. */
@Internal
public interface KvValueReader {
    /** Whether this reader needs the physical key to reconstruct a complete row. */
    boolean requiresKey();

    /** Returns owned reconstructed response bytes or a slice of stored full-row bytes. */
    @Nullable
    ByteArraySlice response(@Nullable byte[] encodedPhysicalKey, @Nullable byte[] storedValue);

    /** A stateless reader for values that already contain the complete row. */
    static KvValueReader fullRow(KvValueLayout layout) {
        return new KvValueReader() {
            @Override
            public boolean requiresKey() {
                return false;
            }

            @Override
            public ByteArraySlice response(@Nullable byte[] key, @Nullable byte[] value) {
                return layout.toValueBodySlice(value);
            }
        };
    }

    /** A session reader for values whose key fields must be restored. */
    static KvValueReader keyExcluded(KeyExcludedValueCodec.Decoder decoder) {
        return new KvValueReader() {
            @Override
            public boolean requiresKey() {
                return true;
            }

            @Override
            public ByteArraySlice response(@Nullable byte[] key, @Nullable byte[] value) {
                if (value == null) {
                    return null;
                }
                BinaryValue restored = decoder.decode(checkNotNull(key), value);
                return ByteArraySlice.wrap(
                        ValueEncoder.encodeValue(restored.schemaId, restored.row));
            }
        };
    }
}
