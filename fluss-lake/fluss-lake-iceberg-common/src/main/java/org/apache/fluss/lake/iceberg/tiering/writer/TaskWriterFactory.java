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

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.PropertyUtil;

import javax.annotation.Nullable;

import java.util.Set;

import static org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT;

/** A factory to create Iceberg {@link TaskWriter}. */
public class TaskWriterFactory {

    /** Uses an equality delta writer when the table has identifier fields. */
    public static TaskWriter<Record> createTaskWriter(
            Table table, @Nullable String partition, int bucket) {
        Schema schema = table.schema();
        Set<Integer> equalityFieldIds = schema.identifierFieldIds();
        if (equalityFieldIds.isEmpty()) {
            return createAppendWriter(table, partition, bucket);
        }
        FileFormat format = fileFormat(table);
        return new GenericRecordDeltaWriter(
                table,
                TypeUtil.select(schema, equalityFieldIds),
                equalityFieldIds.stream().mapToInt(Integer::intValue).toArray(),
                format,
                outputFileFactory(table, bucket, format),
                targetFileSize(table),
                partition,
                bucket);
    }

    /** Caps the compaction target at the smaller of the read split size and write target size. */
    public static long compactionTargetSize(Table table) {
        long splitSize =
                PropertyUtil.propertyAsLong(
                        table.properties(),
                        TableProperties.SPLIT_SIZE,
                        TableProperties.SPLIT_SIZE_DEFAULT);
        return Math.min(splitSize, targetFileSize(table));
    }

    /** Writes data files only, including for keyed tables whose deletes come by position. */
    static GenericRecordAppendOnlyWriter createAppendWriter(
            Table table, @Nullable String partition, int bucket) {
        return createAppendWriter(table, table.schema(), fileFormat(table), partition, bucket);
    }

    static GenericRecordAppendOnlyWriter createAppendWriter(
            Table table,
            Schema dataSchema,
            FileFormat format,
            @Nullable String partition,
            int bucket) {
        return new GenericRecordAppendOnlyWriter(
                table,
                dataSchema,
                format,
                outputFileFactory(table, bucket, format),
                targetFileSize(table),
                partition,
                bucket);
    }

    private static OutputFileFactory outputFileFactory(Table table, int bucket, FileFormat format) {
        return OutputFileFactory.builderFor(table, bucket, 0).format(format).build();
    }

    static FileFormat fileFormat(Table icebergTable) {
        String formatString =
                PropertyUtil.propertyAsString(
                        icebergTable.properties(),
                        TableProperties.DEFAULT_FILE_FORMAT,
                        TableProperties.DEFAULT_FILE_FORMAT_DEFAULT);
        return FileFormat.fromString(formatString);
    }

    private static long targetFileSize(Table icebergTable) {
        return PropertyUtil.propertyAsLong(
                icebergTable.properties(),
                WRITE_TARGET_FILE_SIZE_BYTES,
                WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT);
    }
}
