/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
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
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.server.kv.historical.HistoricalKvKeyEncoder;
import org.apache.fluss.server.kv.historical.HistoricalKvTombstone;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.Key;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.TruncateReason;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.utils.BytesUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Accesses a KV tablet's local prewrite buffer and RocksDB state. */
@Internal
public final class KvStateAccessor {

    private final KvPreWriteBuffer preWriteBuffer;
    private final RocksDBKv rocksDBKv;
    private final boolean historicalPartition;
    private final KvKeyLayout keyLayout;
    @Nullable private final KvVisibilityFilter visibilityFilter;

    KvStateAccessor(
            KvPreWriteBuffer preWriteBuffer,
            RocksDBKv rocksDBKv,
            boolean historicalPartition,
            KvKeyLayout keyLayout,
            @Nullable KvVisibilityFilter visibilityFilter) {
        this.keyLayout = keyLayout;
        this.preWriteBuffer = preWriteBuffer;
        this.rocksDBKv = rocksDBKv;
        this.historicalPartition = historicalPartition;
        this.visibilityFilter = visibilityFilter;
    }

    /**
     * Encodes the logical primary key into the physical key used by this state.
     *
     * <p>Normal PLAIN KV state keeps the primary key unchanged. Namespaced state prefixes the DATA
     * namespace. Historical KV state encodes the original partition context because multiple
     * original partitions share one historical KV tablet. {@code originalPartitionName} is null for
     * normal state and must be present for historical state.
     */
    public Key encodeKey(byte[] primaryKey, @Nullable String originalPartitionName) {
        if (!historicalPartition) {
            checkArgument(
                    originalPartitionName == null,
                    "A normal KV state key must not carry an original partition name");
            return Key.of(keyLayout.encode(KvNamespace.DATA, primaryKey));
        }

        String partitionName =
                checkNotNull(originalPartitionName, "originalPartitionName must not be null");
        checkArgument(!partitionName.isEmpty(), "originalPartitionName must not be empty");
        return Key.of(HistoricalKvKeyEncoder.encode(partitionName, primaryKey));
    }

    /** Encodes the remaining bytes of the logical primary key into a physical state key. */
    public Key encodeKey(ByteBuffer primaryKey, @Nullable String originalPartitionName) {
        if (!historicalPartition) {
            checkArgument(
                    originalPartitionName == null,
                    "A normal KV state key must not carry an original partition name");
            return Key.of(keyLayout.encode(KvNamespace.DATA, primaryKey));
        }
        return encodeKey(BytesUtils.toArray(primaryKey), originalPartitionName);
    }

    /** Looks up local state, preserving the distinction between missing keys and deletes. */
    public KvStateLookupResult lookupLocal(Key key) throws IOException {
        KvStateLookupResult preWriteResult = lookupPreWriteBuffer(key);
        return preWriteResult.status() == KvStateLookupResult.Status.NOT_FOUND
                ? lookupFlushed(key)
                : filterInvisible(preWriteResult);
    }

    /** Reads local state in input order, batching only keys absent from the prewrite buffer. */
    public List<KvStateLookupResult> lookupLocal(List<Key> keys) throws IOException {
        if (keys.isEmpty()) {
            return Collections.emptyList();
        }
        List<KvStateLookupResult> results = new ArrayList<>(keys.size());
        List<Key> misses = new ArrayList<>();
        int[] positions = new int[keys.size()];
        for (Key key : keys) {
            KvStateLookupResult buffered = lookupPreWriteBuffer(key);
            if (buffered.status() == KvStateLookupResult.Status.NOT_FOUND) {
                positions[misses.size()] = results.size();
                misses.add(key);
            }
            results.add(filterInvisible(buffered));
        }
        if (misses.isEmpty()) {
            return results;
        }
        if (misses.size() == keys.size()) {
            return lookupFlushed(misses);
        }
        List<KvStateLookupResult> flushed = lookupFlushed(misses);
        for (int i = 0; i < flushed.size(); i++) {
            results.set(positions[i], flushed.get(i));
        }
        return results;
    }

    /**
     * Returns the version offset in the value tag of the key's current value, or {@link
     * KvPreWriteBuffer#NO_SUPERSEDED_VERSION} if the key has no value.
     */
    long lookupVersionOffset(Key key, KvValueLayout valueLayout) throws IOException {
        KvStateLookupResult result = lookupLocal(key);
        return result.isPresent()
                ? valueLayout.readValueTag(result.value())
                : KvPreWriteBuffer.NO_SUPERSEDED_VERSION;
    }

    /**
     * Looks up a decoded value from the prewrite buffer, then uses saved results or RocksDB on a
     * miss.
     *
     * <p>A delete in the prewrite buffer stops fallback. When a fallback is supplied, its saved
     * value is returned directly without reading RocksDB or decoding it again.
     *
     * <p>Callers must hold the KV lock. Write batches must keep the write lock throughout apply so
     * their prewrite mutations remain visible to later records in the batch. A decoder may return a
     * row backed by reusable storage; consume it before the next lookup.
     *
     * @param storageKey the local-state key, including the historical partition prefix when needed
     * @param valueDecoder decodes values read from local state using the physical key
     * @param fallbackLookup an in-memory lookup of previously saved results, or null to read
     *     RocksDB on a prewrite buffer miss
     */
    @Nullable
    public BinaryValue lookup(
            Key storageKey,
            KvStateValueDecoder valueDecoder,
            @Nullable Supplier<BinaryValue> fallbackLookup)
            throws IOException {
        KvStateLookupResult localResult;
        if (fallbackLookup == null) {
            localResult = lookupLocal(storageKey);
        } else {
            KvStateLookupResult preWriteResult = lookupPreWriteBuffer(storageKey);
            if (preWriteResult.status() == KvStateLookupResult.Status.NOT_FOUND) {
                return fallbackLookup.get();
            }
            localResult = filterInvisible(preWriteResult);
        }
        return localResult.isPresent()
                ? valueDecoder.decode(storageKey.get(), localResult.value())
                : null;
    }

    /** Adds an insert mutation to the prewrite buffer. */
    public void insert(Key key, byte[] value, long logOffset) {
        if (historicalPartition) {
            checkArgument(value.length > 0, "Historical KV insert value must not be empty");
        }
        preWriteBuffer.insert(key, value, logOffset);
    }

    /** Adds an update mutation to the prewrite buffer. */
    public void update(
            Key key, @Nullable byte[] value, long logOffset, long supersededVersionOffset) {
        if (historicalPartition) {
            checkNotNull(value, "Historical KV update value must not be null");
            checkArgument(value.length > 0, "Historical KV update value must not be empty");
        }
        preWriteBuffer.update(key, value, logOffset, supersededVersionOffset);
    }

    /** Adds a delete mutation to the prewrite buffer. */
    public void delete(Key key, long logOffset, long supersededVersionOffset) {
        preWriteBuffer.delete(key, logOffset, supersededVersionOffset);
    }

    /** Writes or deletes (when value is null) system state without changing business rowCount. */
    public void putSystemRecord(Key key, @Nullable byte[] value, long logOffset) {
        preWriteBuffer.putSystemRecord(key, value, logOffset);
    }

    /** Truncates pending mutations to the given log offset. */
    public void truncateTo(long logOffset, TruncateReason reason) {
        preWriteBuffer.truncateTo(logOffset, reason);
    }

    /** Looks up flushed RocksDB state, applying the visibility filter. */
    KvStateLookupResult lookupFlushed(Key key) throws IOException {
        return fromFlushedValue(rocksDBKv.get(key.get()));
    }

    /** Reads flushed state in input order without consulting the prewrite buffer. */
    List<KvStateLookupResult> lookupFlushed(List<Key> keys) throws IOException {
        if (keys.isEmpty()) {
            return Collections.emptyList();
        }
        if (keys.size() == 1) {
            return Collections.singletonList(lookupFlushed(keys.get(0)));
        }
        List<byte[]> rawKeys = new ArrayList<>(keys.size());
        for (Key key : keys) {
            rawKeys.add(key.get());
        }
        List<KvStateLookupResult> results = new ArrayList<>(keys.size());
        for (byte[] value : rocksDBKv.multiGet(rawKeys)) {
            results.add(fromFlushedValue(value));
        }
        return results;
    }

    /** Looks up the prewrite buffer, distinguishing missing keys from pending deletes. */
    private KvStateLookupResult lookupPreWriteBuffer(Key key) {
        KvPreWriteBuffer.Value preWriteValue = preWriteBuffer.get(key);
        if (preWriteValue == null) {
            return KvStateLookupResult.notFound();
        }
        byte[] value = preWriteValue.get();
        return value == null ? KvStateLookupResult.deleted() : KvStateLookupResult.present(value);
    }

    private KvStateLookupResult fromFlushedValue(@Nullable byte[] value) {
        if (value == null) {
            return KvStateLookupResult.notFound();
        }
        // Historical KV tablets persist deletes as offset-tagged tombstones so that a local miss
        // does not expose a stale value from lake storage after the buffered delete is flushed.
        return historicalPartition && HistoricalKvTombstone.isTombstone(value)
                ? KvStateLookupResult.deleted()
                : filterInvisible(KvStateLookupResult.present(value));
    }

    private KvStateLookupResult filterInvisible(KvStateLookupResult result) {
        return visibilityFilter != null
                        && result.isPresent()
                        && !visibilityFilter.isVisible(result.value())
                ? KvStateLookupResult.notFound()
                : result;
    }
}
