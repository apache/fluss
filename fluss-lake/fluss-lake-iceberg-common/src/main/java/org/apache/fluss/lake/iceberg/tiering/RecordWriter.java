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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.lake.iceberg.utils.IcebergUtils;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.types.RowType;

import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.TaskWriter;

import java.io.IOException;

/** Base writer for tiering one Fluss bucket to Iceberg. */
public abstract class RecordWriter implements LakeWriter<IcebergWriteResult> {

    protected final TaskWriter<Record> taskWriter;
    protected final Table icebergTable;
    protected final int bucket;
    protected final FlussRecordAsIcebergRecord flussRecordAsIcebergRecord;

    public RecordWriter(
            TaskWriter<Record> taskWriter,
            Table icebergTable,
            RowType flussRowType,
            TableBucket tableBucket) {
        this.taskWriter = taskWriter;
        this.icebergTable = icebergTable;
        this.bucket = tableBucket.getBucket();
        Schema icebergSchema = icebergTable.schema();
        this.flussRecordAsIcebergRecord =
                new FlussRecordAsIcebergRecord(
                        tableBucket.getBucket(),
                        icebergSchema.asStruct(),
                        flussRowType,
                        IcebergUtils.isLegacyTable(icebergSchema));
    }

    @Override
    public IcebergWriteResult complete() throws IOException {
        return new IcebergWriteResult(taskWriter.complete(), icebergTable.specs(), null);
    }

    @Override
    public void close() throws IOException {
        if (taskWriter != null) {
            taskWriter.close();
        }
    }
}
