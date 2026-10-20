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

import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.server.kv.historical.HistoricalKvTombstone;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer;
import org.apache.fluss.server.kv.prewrite.KvPreWriteBuffer.Key;
import org.apache.fluss.server.kv.rocksdb.RocksDBKv;
import org.apache.fluss.server.kv.rocksdb.RocksDBResourceContainer;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;

import io.github.fluss_contrib.rocksdb.RocksDB;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.function.Supplier;

import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link KvStateAccessor}. */
class KvStateAccessorTest {

    private final RocksDBResourceContainer options =
            new RocksDBResourceContainer(new Configuration(), null);
    private final TestingRocksDBKv rocksDBKv = new TestingRocksDBKv(options);
    private final KvStateAccessor stateAccessor =
            new KvStateAccessor(
                    new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS),
                    rocksDBKv,
                    true,
                    KvKeyLayout.PLAIN,
                    null);
    private final ValueDecoder valueDecoder =
            new ValueDecoder(
                    new TestingSchemaGetter(DEFAULT_SCHEMA_ID, DATA1_SCHEMA),
                    KvFormat.COMPACTED,
                    KvValueLayout.TAGGED);
    private final KvStateValueDecoder localValueDecoder =
            (key, value) -> valueDecoder.decodeValue(value);
    private final Key key = stateAccessor.encodeKey(new byte[] {1}, "20240107");

    @BeforeAll
    static void loadLibrary() {
        RocksDB.loadLibrary();
    }

    @AfterEach
    void closeOptions() throws Exception {
        options.close();
    }

    @Test
    void testReusesSavedValueWithoutRocksDBLookup() throws Exception {
        BinaryValue savedValue = binaryValue("saved");

        assertThat(stateAccessor.lookup(key, localValueDecoder, () -> savedValue))
                .isSameAs(savedValue);
        assertThat(stateAccessor.lookup(key, localValueDecoder, () -> null)).isNull();
        assertThat(rocksDBKv.pointReads).isEmpty();
        assertThat(rocksDBKv.batchReads).isEmpty();
    }

    @Test
    void testBufferedUpdateAndDeleteOverrideSavedValue() throws Exception {
        Supplier<BinaryValue> savedLookup =
                () -> {
                    throw new AssertionError(
                            "A buffered mutation must stop fallback to saved state");
                };
        BinaryValue updatedValue = binaryValue("updated");
        stateAccessor.update(
                key,
                ValueEncoder.forLayout(KvValueLayout.TAGGED).encodeValue(updatedValue, 0L),
                0L,
                KvPreWriteBuffer.NO_SUPERSEDED_VERSION);
        assertThat(stateAccessor.lookup(key, localValueDecoder, savedLookup))
                .isEqualTo(updatedValue);
        assertThat(stateAccessor.lookup(key, localValueDecoder, null)).isEqualTo(updatedValue);

        // A delete must mask the saved value so a later record cannot resurrect it.
        stateAccessor.delete(key, 1L, KvPreWriteBuffer.NO_SUPERSEDED_VERSION);
        assertThat(stateAccessor.lookup(key, localValueDecoder, savedLookup)).isNull();
        assertThat(stateAccessor.lookup(key, localValueDecoder, null)).isNull();
        assertThat(rocksDBKv.pointReads).isEmpty();
        assertThat(rocksDBKv.batchReads).isEmpty();
    }

    @Test
    void testInvisiblePrewriteMasksSavedAndLocalValues() throws Exception {
        KvStateAccessor accessor =
                new KvStateAccessor(
                        new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS),
                        null,
                        false,
                        KvKeyLayout.NAMESPACED,
                        value -> false);
        accessor.update(
                key,
                ValueEncoder.forLayout(KvValueLayout.TAGGED)
                        .encodeValue(binaryValue("hidden"), 10L),
                0L,
                KvPreWriteBuffer.NO_SUPERSEDED_VERSION);
        assertThat(accessor.lookupLocal(key).isPresent()).isFalse();
        assertThat(accessor.lookup(key, localValueDecoder, null)).isNull();
        assertThat(accessor.lookup(key, localValueDecoder, () -> binaryValue("stale"))).isNull();
    }

    @Test
    void testLocalLookupPreservesMissingAndDeletedStates() throws Exception {
        BinaryValue value = binaryValue("local");
        byte[] encodedValue = ValueEncoder.forLayout(KvValueLayout.TAGGED).encodeValue(value, 1L);

        // The local probe must schedule lake lookup only for a true miss, not a tombstone.
        assertThat(stateAccessor.lookupLocal(key)).isEqualTo(KvStateLookupResult.notFound());
        rocksDBKv.pointResult = HistoricalKvTombstone.encode(0L);
        assertThat(stateAccessor.lookupLocal(key)).isEqualTo(KvStateLookupResult.deleted());
        rocksDBKv.pointResult = encodedValue;
        assertThat(stateAccessor.lookup(key, localValueDecoder, null)).isEqualTo(value);
        assertThat(rocksDBKv.pointReads).containsExactly(key, key, key);
    }

    @Test
    void testSystemStateWritesDoNotChangeRowCount() throws Exception {
        KvPreWriteBuffer buffer = new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS);
        KvStateAccessor accessor =
                new KvStateAccessor(buffer, rocksDBKv, false, KvKeyLayout.NAMESPACED, null);
        Key systemKey = Key.of(new byte[] {1, 2});
        accessor.putSystemRecord(systemKey, new byte[] {3}, 0L);
        assertThat(accessor.lookupLocal(systemKey).value()).containsExactly((byte) 3);
        accessor.putSystemRecord(systemKey, null, 1L);
        assertThat(accessor.lookupLocal(systemKey).isDeleted()).isTrue();
        assertThat(buffer.prepareFlush(2L).rowCountDiff()).isZero();
    }

    @Test
    void testEncodeNormalStateKeyFromByteBuffer() {
        KvPreWriteBuffer buffer = new KvPreWriteBuffer(TestingMetricGroups.TABLET_SERVER_METRICS);
        KvStateAccessor plain = new KvStateAccessor(buffer, null, false, KvKeyLayout.PLAIN, null);
        KvStateAccessor namespaced =
                new KvStateAccessor(buffer, null, false, KvKeyLayout.NAMESPACED, null);
        ByteBuffer primaryKey = ByteBuffer.wrap(new byte[] {8, 9, 7, 6}, 1, 3).slice();
        primaryKey.position(1);
        primaryKey.limit(2);

        assertThat(plain.encodeKey(primaryKey, null).get()).containsExactly((byte) 7);
        assertThat(namespaced.encodeKey(primaryKey, null).get())
                .containsExactly(KvNamespace.DATA.id(), (byte) 7);
        assertThat(primaryKey.position()).isEqualTo(1);
        assertThat(primaryKey.limit()).isEqualTo(2);
    }

    @Test
    void testPrefetchExcludesBufferedValuesAndDeletesAndPreservesMisses() throws Exception {
        Key buffered = Key.of(new byte[] {2});
        Key deleted = Key.of(new byte[] {3});
        Key missing = Key.of(new byte[] {4});
        byte[] stored = new byte[] {10};
        stateAccessor.update(buffered, new byte[] {20}, 0L, KvPreWriteBuffer.NO_SUPERSEDED_VERSION);
        stateAccessor.delete(deleted, 1L, KvPreWriteBuffer.NO_SUPERSEDED_VERSION);
        rocksDBKv.batchResults = Arrays.asList(stored, null);
        KvStateAccessor batch =
                stateAccessor.prefetchRocksDBValues(
                        new LinkedHashSet<>(Arrays.asList(key, buffered, deleted, missing, key)));
        assertThat(batch.lookupLocal(key).value()).isSameAs(stored);
        assertThat(batch.lookupLocal(missing)).isEqualTo(KvStateLookupResult.notFound());
        assertThat(batch.lookupLocal(buffered).value()).containsExactly((byte) 20);
        assertThat(batch.lookupLocal(deleted).isDeleted()).isTrue();
        stateAccessor.delete(key, 2L, KvPreWriteBuffer.NO_SUPERSEDED_VERSION);
        assertThat(batch.lookupLocal(key).isDeleted()).isTrue();
        assertThat(rocksDBKv.batchReads).containsExactly(Arrays.asList(key, missing));
        assertThat(rocksDBKv.pointReads).isEmpty();
    }

    @Test
    void testPrefetchPropagatesReadErrors() {
        rocksDBKv.failMultiGet = true;
        assertThatThrownBy(() -> stateAccessor.prefetchRocksDBValues(Collections.singleton(key)))
                .isInstanceOf(IOException.class)
                .hasMessage("read failed");
        assertThat(rocksDBKv.batchReads).containsExactly(Collections.singletonList(key));
        assertThat(rocksDBKv.pointReads).isEmpty();
    }

    private static final class TestingRocksDBKv extends RocksDBKv {
        private final List<Key> pointReads = new ArrayList<>();
        private final List<List<Key>> batchReads = new ArrayList<>();
        private byte[] pointResult;
        private List<byte[]> batchResults = Collections.emptyList();
        private boolean failMultiGet;

        private TestingRocksDBKv(RocksDBResourceContainer options) {
            super(options, null, null, null, null, 0, 0, 0, 0L, Integer.MAX_VALUE);
        }

        @Override
        public byte[] get(byte[] key) {
            pointReads.add(Key.of(key));
            return pointResult;
        }

        @Override
        public List<byte[]> multiGet(List<byte[]> keys) throws IOException {
            List<Key> batch = new ArrayList<>();
            for (byte[] key : keys) {
                batch.add(Key.of(key));
            }
            batchReads.add(batch);
            if (failMultiGet) {
                throw new IOException("read failed");
            }
            return batchResults;
        }
    }

    private static BinaryValue binaryValue(String value) {
        return new BinaryValue(
                DEFAULT_SCHEMA_ID, compactedRow(DATA1_ROW_TYPE, new Object[] {1, value}));
    }
}
