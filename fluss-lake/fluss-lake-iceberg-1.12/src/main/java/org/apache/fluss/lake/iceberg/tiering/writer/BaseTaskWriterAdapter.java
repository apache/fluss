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

package org.apache.fluss.lake.iceberg.tiering.writer;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.io.OutputFileFactory;

import javax.annotation.Nullable;

/**
 * Adapts Iceberg 1.12's {@link BaseTaskWriter} for the shared record writers. The constructor must
 * match the one in fluss-lake-iceberg-common.
 */
abstract class BaseTaskWriterAdapter extends BaseTaskWriter<Record> {

    BaseTaskWriterAdapter(
            Table table,
            Schema dataSchema,
            FileFormat format,
            OutputFileFactory fileFactory,
            long targetFileSize,
            @Nullable int[] equalityFieldIds) {
        super(
                table.spec(),
                format,
                createWriterFactory(table, dataSchema, format, equalityFieldIds),
                fileFactory,
                table.io(),
                targetFileSize);
    }

    private static GenericFileWriterFactory createWriterFactory(
            Table table, Schema dataSchema, FileFormat format, @Nullable int[] equalityFieldIds) {
        GenericFileWriterFactory.Builder builder =
                new GenericFileWriterFactory.Builder(table)
                        .dataFileFormat(format)
                        .dataSchema(dataSchema);
        if (equalityFieldIds != null) {
            builder.deleteFileFormat(format)
                    .equalityFieldIds(equalityFieldIds)
                    .equalityDeleteRowSchema(table.schema());
        }
        return builder.build();
    }
}
