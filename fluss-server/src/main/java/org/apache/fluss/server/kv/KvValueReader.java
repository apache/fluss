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
import org.apache.fluss.record.DefaultValueRecordBatch;
import org.apache.fluss.row.encode.KeyExcludedValueCodec;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.utils.ByteArraySlice;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.IOException;
import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Converts stored KV entries to complete logical rows for one read session. */
@Internal
@NotThreadSafe
public final class KvValueReader {
    private final KvValueLayout layout;
    @Nullable private final KeyExcludedValueCodec.Decoder decoder;

    private KvValueReader(KvValueLayout layout, @Nullable KeyExcludedValueCodec.Decoder decoder) {
        this.layout = layout;
        this.decoder = decoder;
    }

    /** Creates a reader for values that already contain the complete row. */
    public static KvValueReader fullRow(KvValueLayout layout) {
        return new KvValueReader(layout, null);
    }

    /** Creates a session reader for values whose key fields must be restored. */
    public static KvValueReader keyExcluded(KeyExcludedValueCodec.Decoder decoder) {
        return new KvValueReader(KvValueLayout.PLAIN, decoder);
    }

    /** Appends the logical value directly to the scan batch. */
    public void appendValueBody(
            Supplier<byte[]> keySupplier,
            byte[] storedValue,
            DefaultValueRecordBatch.Builder builder)
            throws IOException {
        if (decoder == null) {
            builder.append(
                    storedValue,
                    layout.valueBodyOffset(),
                    layout.valueBodyLength(storedValue.length));
            return;
        }
        BinaryValue restored = decoder.decode(checkNotNull(keySupplier.get()), storedValue);
        builder.append(restored.schemaId, restored.row);
    }

    /** Reads owned reconstructed bytes or a slice of stored full-row bytes. */
    @Nullable
    public ByteArraySlice readValueBody(
            @Nullable byte[] encodedPhysicalKey, @Nullable byte[] storedValue) {
        if (storedValue == null) {
            return null;
        }
        if (decoder == null) {
            return layout.toValueBodySlice(storedValue);
        }
        BinaryValue restored = decoder.decode(checkNotNull(encodedPhysicalKey), storedValue);
        return ByteArraySlice.wrap(ValueEncoder.encodeValue(restored.schemaId, restored.row));
    }

    /** Reads a value body, fetching its key only when reconstruction needs it. */
    @Nullable
    public ByteArraySlice readValueBody(
            Supplier<byte[]> keySupplier, @Nullable byte[] storedValue) {
        return readValueBody(decoder == null ? null : keySupplier.get(), storedValue);
    }
}
