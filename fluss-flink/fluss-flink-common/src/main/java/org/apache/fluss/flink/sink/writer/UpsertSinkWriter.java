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

package org.apache.fluss.flink.sink.writer;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.table.FlussTable;
import org.apache.fluss.client.table.writer.DeleteResult;
import org.apache.fluss.client.table.writer.RetractResult;
import org.apache.fluss.client.table.writer.TableWriter;
import org.apache.fluss.client.table.writer.Upsert;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.row.OperationType;
import org.apache.fluss.flink.sink.serializer.FlussSerializationSchema;
import org.apache.fluss.flink.sink.undo.ProducerOffsetReporter;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypeChecks;

import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.flink.utils.FlinkConversions.toFlussRowType;

/** Writes updates to a Fluss primary key table. */
public class UpsertSinkWriter<InputT> extends FlinkSinkWriter<InputT> {

    private transient UpsertWriter upsertWriter;
    private transient int writeSchemaId;

    /**
     * Optional context for reporting offsets to the upstream UndoRecoveryOperator.
     *
     * <p>When provided (non-null), the writer will report offsets after each successful write
     * operation. This is used when the UndoRecoveryOperator manages state for aggregation tables.
     *
     * <p>When null, offset reporting is skipped (for non-aggregation tables).
     */
    @Nullable private final ProducerOffsetReporter offsetReporter;

    /** Whether the sink opted in to RETRACT operations. */
    private final boolean retractEnabled;

    /** Creates a writer with the existing upsert and delete behavior. */
    public UpsertSinkWriter(
            TablePath tablePath,
            Configuration flussConfig,
            RowType tableRowType,
            @Nullable int[] targetColumnIndexes,
            MailboxExecutor mailboxExecutor,
            FlussSerializationSchema<InputT> flussSerializationSchema,
            @Nullable ProducerOffsetReporter offsetReporter) {
        this(
                tablePath,
                flussConfig,
                tableRowType,
                targetColumnIndexes,
                mailboxExecutor,
                flussSerializationSchema,
                offsetReporter,
                false);
    }

    /** Creates a writer with the supplied retract capability. */
    @Internal
    public UpsertSinkWriter(
            TablePath tablePath,
            Configuration flussConfig,
            RowType tableRowType,
            @Nullable int[] targetColumnIndexes,
            MailboxExecutor mailboxExecutor,
            FlussSerializationSchema<InputT> flussSerializationSchema,
            @Nullable ProducerOffsetReporter offsetReporter,
            boolean retractEnabled) {
        super(
                tablePath,
                flussConfig,
                tableRowType,
                targetColumnIndexes,
                mailboxExecutor,
                flussSerializationSchema);
        this.offsetReporter = offsetReporter;
        this.retractEnabled = retractEnabled;
    }

    @Override
    protected org.apache.fluss.types.RowType prepareWriteSchema(TableInfo current) {
        writeSchemaId = current.getSchemaId();
        if (retractEnabled && tableRowType.getFieldCount() < current.getRowType().getFieldCount()) {
            FlussTable targetTable = (FlussTable) table;
            // Flink's enclosing ROW nullability is independent of the physical columns.
            org.apache.fluss.types.RowType inputType =
                    toFlussRowType((RowType) tableRowType.copy(current.getRowType().isNullable()));
            SchemaGetter schemas = targetTable.getSchemaGetter();
            for (int id = current.getSchemaId() - 1; id > 0; id--) {
                org.apache.fluss.types.RowType historical = schemas.getSchema(id).getRowType();
                if (historical.getFieldCount() < inputType.getFieldCount()) {
                    break;
                }
                if (DataTypeChecks.equalsIgnoreFieldDescriptionsAndIds(historical, inputType)) {
                    writeSchemaId = id;
                    return historical;
                }
            }
        }
        return current.getRowType();
    }

    @Override
    public void initialize(SinkWriterMetricGroup metricGroup) {
        super.initialize(metricGroup);
        if (retractEnabled) {
            upsertWriter =
                    ((FlussTable) table)
                            .createRetractableUpsertWriter(writeSchemaId, targetColumnIndexes);
        } else {
            Upsert upsert = table.newUpsert();
            if (targetColumnIndexes != null) {
                upsert = upsert.partialUpdate(targetColumnIndexes);
            }
            upsertWriter = upsert.createWriter();
        }
        LOG.info("Finished opening Fluss {}.", this.getClass().getSimpleName());
    }

    @Override
    CompletableFuture<?> writeRow(OperationType opType, InternalRow internalRow) {
        if (opType == OperationType.RETRACT) {
            if (!retractEnabled) {
                throw new UnsupportedOperationException(
                        "Received RETRACT operation without sink.enable-retract enabled.");
            }
            CompletableFuture<RetractResult> future = upsertWriter.retract(internalRow);
            if (offsetReporter != null) {
                return future.thenAccept(
                        result ->
                                reportOffsetIfAvailable(
                                        result.getBucket(), result.getLogEndOffset()));
            }
            return future;
        } else if (opType == OperationType.UPSERT) {
            CompletableFuture<UpsertResult> future = upsertWriter.upsert(internalRow);
            if (offsetReporter != null) {
                return future.thenAccept(
                        result ->
                                reportOffsetIfAvailable(
                                        result.getBucket(), result.getLogEndOffset()));
            }
            return future;
        } else if (opType == OperationType.DELETE) {
            CompletableFuture<DeleteResult> future = upsertWriter.delete(internalRow);
            if (offsetReporter != null) {
                return future.thenAccept(
                        result ->
                                reportOffsetIfAvailable(
                                        result.getBucket(), result.getLogEndOffset()));
            }
            return future;
        } else {
            throw new UnsupportedOperationException("Unsupported operation type: " + opType);
        }
    }

    /**
     * Reports the offset to the upstream UndoRecoveryOperator if the bucket and offset are
     * available.
     */
    private void reportOffsetIfAvailable(@Nullable TableBucket bucket, long logEndOffset) {
        if (offsetReporter != null && bucket != null && logEndOffset >= 0) {
            offsetReporter.reportOffset(bucket, logEndOffset);
        }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException, InterruptedException {
        upsertWriter.flush();
        checkAsyncException();
    }

    @Override
    TableWriter getTableWriter() {
        return upsertWriter;
    }
}
