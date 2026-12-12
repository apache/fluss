/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.tiering.writer;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for the position deletes written by {@link GenericRecordDeltaWriter}. */
class GenericRecordDeltaWriterTest {

    private static final Schema SCHEMA =
            new Schema(
                    Collections.singletonList(required(1, "id", Types.IntegerType.get())),
                    Collections.singleton(1));

    private InMemoryCatalog catalog;

    @BeforeEach
    void setUp() {
        catalog = new InMemoryCatalog();
        catalog.initialize(
                "test_catalog",
                Collections.singletonMap(CatalogProperties.WAREHOUSE_LOCATION, "/warehouse"));
        catalog.createNamespace(Namespace.of("test_db"));
    }

    @AfterEach
    void tearDown() throws IOException {
        catalog.close();
    }

    @Test
    void testPositionDeleteReferencesItsDataFile() throws IOException {
        Table table = createTable("pk_table", Collections.emptyMap());

        try (GenericRecordDeltaWriter writer = createWriter(table)) {
            writer.write(record(0));
            writer.delete(record(0));
            WriteResult result = writer.complete();

            assertThat(referencedDataFiles(result)).isEqualTo(dataFiles(result)).hasSize(1);
        }
    }

    @Test
    void testPositionDeletesReferenceTheirDataFilesAfterRollover() throws IOException {
        // Iceberg checks the file size every 1000 rows, so a 1-byte target rolls at row 1000
        Table table =
                createTable(
                        "pk_table_rollover",
                        Collections.singletonMap(
                                TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1"));

        try (GenericRecordDeltaWriter writer = createWriter(table)) {
            for (int id = 0; id <= 1000; id++) {
                writer.write(record(id));
            }
            writer.delete(record(0));
            writer.delete(record(1000));
            WriteResult result = writer.complete();

            assertThat(dataFiles(result)).hasSize(2);
            assertThat(referencedDataFiles(result))
                    .containsExactlyInAnyOrderElementsOf(dataFiles(result));
        }
    }

    private Table createTable(String name, Map<String, String> properties) {
        return catalog.createTable(
                TableIdentifier.of("test_db", name),
                SCHEMA,
                PartitionSpec.unpartitioned(),
                properties);
    }

    private static GenericRecordDeltaWriter createWriter(Table table) {
        return (GenericRecordDeltaWriter) TaskWriterFactory.createTaskWriter(table, null, 0);
    }

    private static List<String> dataFiles(WriteResult result) {
        return Arrays.stream(result.dataFiles())
                .map(ContentFile::location)
                .collect(Collectors.toList());
    }

    private static List<String> referencedDataFiles(WriteResult result) {
        return Arrays.stream(result.deleteFiles())
                .map(ContentFileUtil::referencedDataFileLocation)
                .collect(Collectors.toList());
    }

    private static Record record(int id) {
        GenericRecord record = GenericRecord.create(SCHEMA);
        record.set(0, id);
        return record;
    }
}
