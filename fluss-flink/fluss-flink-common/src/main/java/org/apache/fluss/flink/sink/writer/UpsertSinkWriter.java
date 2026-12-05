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
import org.apache.fluss.flink.row.RowWithOp;
import org.apache.fluss.flink.sink.PlannedTableSchema;
import org.apache.fluss.flink.sink.serializer.FlussSerializationSchema;
import org.apache.fluss.flink.sink.serializer.RowDataSerializationSchema.SqlRetractRow;
import org.apache.fluss.flink.sink.undo.ProducerOffsetReporter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.ProjectedRow;

import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

/** Writes updates to a Fluss primary key table. */
public class UpsertSinkWriter<InputT> extends FlinkSinkWriter<InputT> {

    private transient UpsertWriter upsertWriter;
    @Nullable private transient UpsertWriter unboundRetractWriter;
    @Nullable private transient int[] presentInputColumns;
    @Nullable private final PlannedTableSchema plannedRetractSchema;
    @Nullable private transient UpsertWriter plannedSchemaRetractWriter;
    @Nullable private transient ProjectedRow historicalRetractRow;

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
                false,
                null);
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
            boolean retractEnabled,
            @Nullable PlannedTableSchema plannedRetractSchema) {
        super(
                tablePath,
                flussConfig,
                tableRowType,
                targetColumnIndexes,
                mailboxExecutor,
                flussSerializationSchema);
        this.offsetReporter = offsetReporter;
        this.retractEnabled = retractEnabled;
        this.plannedRetractSchema = plannedRetractSchema;
    }

    @Override
    public void initialize(SinkWriterMetricGroup metricGroup) {
        super.initialize(metricGroup);
        Upsert upsert = table.newUpsert();
        if (targetColumnIndexes != null) {
            upsert = upsert.partialUpdate(targetColumnIndexes);
        }
        upsertWriter = upsert.createWriter();
        TableInfo current = table.getTableInfo();
        if (plannedRetractSchema != null && plannedRetractSchema.isVersionOf(current)) {
            if (plannedRetractSchema.getSchemaId() == current.getSchemaId()) {
                plannedSchemaRetractWriter = upsertWriter;
            } else {
                // ADD COLUMN preserves the historical schema as a prefix of the aligned row.
                historicalRetractRow =
                        ProjectedRow.from(
                                IntStream.range(0, tableRowType.getFieldCount()).toArray());
                Upsert historical =
                        ((FlussTable) table).newUpsertForSchema(plannedRetractSchema.getSchemaId());
                plannedSchemaRetractWriter =
                        historical.partialUpdate(targetColumnIndexes).createWriter();
            }
        }
        LOG.info("Finished opening Fluss {}.", this.getClass().getSimpleName());
    }

    @Override
    CompletableFuture<?> writeRow(OperationType opType, InternalRow internalRow) {
        return writeRow(opType, internalRow, upsertWriter);
    }

    @Override
    CompletableFuture<?> writeRow(RowWithOp row) {
        if (row.getOperationType() != OperationType.RETRACT) {
            return super.writeRow(row);
        }
        if (plannedSchemaRetractWriter != null) {
            InternalRow retractRow = row.getRow();
            if (historicalRetractRow != null) {
                retractRow = historicalRetractRow.replaceRow(retractRow);
            }
            return writeRow(OperationType.RETRACT, retractRow, plannedSchemaRetractWriter);
        }
        if (!(row instanceof SqlRetractRow)) {
            return super.writeRow(row);
        }
        int[] columns = ((SqlRetractRow) row).getPresentInputColumns();
        if (unboundRetractWriter == null || !Arrays.equals(columns, presentInputColumns)) {
            presentInputColumns = columns;
            if (targetColumnIndexes != null) {
                columns =
                        Arrays.stream(columns)
                                .filter(
                                        column ->
                                                Arrays.stream(targetColumnIndexes)
                                                        .anyMatch(target -> target == column))
                                .toArray();
            }
            unboundRetractWriter = table.newUpsert().partialUpdate(columns).createWriter();
        }
        return writeRow(row.getOperationType(), row.getRow(), unboundRetractWriter);
    }

    private CompletableFuture<?> writeRow(
            OperationType opType, InternalRow internalRow, UpsertWriter writer) {
        if (opType == OperationType.RETRACT) {
            if (!retractEnabled) {
                throw new UnsupportedOperationException(
                        "Received RETRACT operation without sink.enable-retract enabled.");
            }
            CompletableFuture<RetractResult> future = writer.retract(internalRow);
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
