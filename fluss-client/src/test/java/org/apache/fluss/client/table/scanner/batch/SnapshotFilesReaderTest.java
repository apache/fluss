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

package org.apache.fluss.client.table.scanner.batch;

import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.types.DataTypes;

import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.RocksDB;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests the DATA boundary when reading local snapshot files. */
class SnapshotFilesReaderTest {

    @TempDir private Path tempDir;

    @ParameterizedTest
    @CsvSource({"PLAIN, true", "NAMESPACED, true", "NAMESPACED, false"})
    void testScanDataNamespace(KvKeyLayout keyLayout, boolean includeData) throws Exception {
        RocksDB.loadLibrary();
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).build();
        Path dbPath = tempDir.resolve("snapshot");
        try (Options options = new Options().setCreateIfMissing(true);
                RocksDB db = RocksDB.open(options, dbPath.toString());
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            if (includeData) {
                db.put(
                        keyLayout.encode(KvNamespace.DATA, new byte[] {1}),
                        ValueEncoder.encodeValue(
                                (short) 1, compactedRow(schema.getRowType(), new Object[] {42})));
            }
            if (keyLayout == KvKeyLayout.NAMESPACED) {
                Schema progressSchema = KvNamespace.INDEX_PROGRESS.schema((short) 0);
                db.put(
                        keyLayout.encode(KvNamespace.INDEX_PROGRESS, new byte[] {1}),
                        ValueEncoder.encodeValue(
                                (short) 0,
                                compactedRow(progressSchema.getRowType(), new Object[] {1, 100L})));
            }
            db.flush(flushOptions);
        }
        // Only the business schema is available: system values must never be decoded here.
        try (SnapshotFilesReader reader =
                new SnapshotFilesReader(
                        KvFormat.COMPACTED,
                        dbPath,
                        null,
                        1,
                        schema,
                        new TestingSchemaGetter(1, schema),
                        keyLayout,
                        KvValueLayout.PLAIN)) {
            List<Integer> ids = new ArrayList<>();
            while (reader.hasNext()) {
                InternalRow row = reader.next();
                ids.add(row.getInt(0));
            }
            if (includeData) {
                assertThat(ids).containsExactly(42);
            } else {
                assertThat(ids).isEmpty();
            }
        }
    }
}
