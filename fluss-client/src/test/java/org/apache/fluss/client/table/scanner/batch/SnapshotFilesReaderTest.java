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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.types.DataTypes;

import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.RocksDB;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests the DATA boundary when reading local snapshot files. */
class SnapshotFilesReaderTest {

    @TempDir private Path tempDir;

    @ParameterizedTest
    @CsvSource({"FULL_ROW,true", "FULL_ROW,false", "KEY_EXCLUDED,true", "KEY_EXCLUDED,false"})
    void testScanDataNamespace(KvValueEncoding encoding, boolean includeData) throws Exception {
        KvKeyLayout keyLayout = KvKeyLayout.NAMESPACED;
        RocksDB.loadLibrary();
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).primaryKey("id").build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1, "id")
                        .property(ConfigOptions.TABLE_KV_KEY_LAYOUT, keyLayout)
                        .property(ConfigOptions.TABLE_KV_VALUE_ENCODING, encoding)
                        .build();
        TableInfo tableInfo =
                TableInfo.of(TablePath.of("test_db", "snapshot"), 1L, 1, descriptor, null, 0L, 0L);
        TestingSchemaGetter schemaGetter = new TestingSchemaGetter(1, schema);
        Path dbPath = tempDir.resolve("snapshot");
        try (Options options = new Options().setCreateIfMissing(true);
                RocksDB db = RocksDB.open(options, dbPath.toString());
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            if (includeData) {
                db.put(
                        keyLayout.encode(KvNamespace.DATA, new byte[] {7}),
                        encoding == KvValueEncoding.KEY_EXCLUDED
                                ? new byte[] {1, 0}
                                : ValueEncoder.encodeValue(
                                        (short) 1,
                                        compactedRow(schema.getRowType(), new Object[] {7})));
            }
            db.put(
                    keyLayout.encode(KvNamespace.INDEX_PROGRESS, new byte[] {1}),
                    new byte[] {0, 0, 1, 2, 3});
            db.flush(flushOptions);
        }
        // Only the business schema is available: system values must never be decoded here.
        try (SnapshotFilesReader reader =
                new SnapshotFilesReader(tableInfo, schemaGetter, dbPath, null)) {
            if (includeData) {
                assertThat(reader.hasNext()).isTrue();
                assertThat(reader.next().getInt(0)).isEqualTo(7);
            }
            assertThat(reader.hasNext()).isFalse();
        }
    }
}
