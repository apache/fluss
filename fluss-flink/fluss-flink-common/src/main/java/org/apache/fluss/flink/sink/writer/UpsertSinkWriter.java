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
import org.apache.fluss.client.table.writer.DeleteResult;
import org.apache.fluss.client.table.writer.RetractResult;
import org.apache.fluss.client.table.writer.TableWriter;
import org.apache.fluss.client.table.writer.Upsert;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.row.OperationType;
import org.apache.fluss.flink.sink.serializer.FlussSerializationSchema;
import org.apache.fluss.flink.sink.undo.ProducerOffsetReporter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;

import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.ToLongFunction;

/** Writes updates to a Fluss primary key table. */
public class UpsertSinkWriter<InputT> extends FlinkSinkWriter<InputT> {

    private transient UpsertWriter upsertWriter;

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
        if (retractEnabled && !flussConfig.get(ConfigOptions.CLIENT_WRITER_ENABLE_IDEMPOTENCE)) {
            throw new ValidationException(
                    "sink.enable-retract requires 'client.writer.enable-idempotence' to be enabled.");
        }
    }

    @Override
    public void initialize(SinkWriterMetricGroup metricGroup) {
        super.initialize(metricGroup);
        try {
            validateFullRowRetractSchema();
            Upsert upsert = table.newUpsert();
            if (targetColumnIndexes != null) {
                upsert = upsert.partialUpdate(targetColumnIndexes);
            }
            upsertWriter = upsert.createWriter();
            LOG.info("Finished opening Fluss {}.", this.getClass().getSimpleName());
        } catch (Throwable t) {
            try {
                close();
            } catch (Exception closeException) {
                LOG.warn(
                        "Failed to close {} after initialization failure.",
                        this.getClass().getSimpleName(),
                        closeException);
            }
            throw t;
        }
    }

    private void validateFullRowRetractSchema() {
        if (!retractEnabled || targetColumnIndexes != null) {
            return;
        }
        int plannedFieldCount = tableRowType.getFieldCount();
        TableInfo tableInfo = table.getTableInfo();
        int currentFieldCount = tableInfo.getRowType().getFieldCount();
        if (plannedFieldCount < currentFieldCount) {
            throw new ValidationException(
                    String.format(
                            "Table %s currently has %d columns, but this retract-enabled full-row sink "
                                    + "was planned with %d columns. Restarting a full-row retract sink "
                                    + "after ADD COLUMN is not supported because absent columns cannot be "
                                    + "distinguished from explicit NULLs. Recompile the job against the "
                                    + "latest schema, or specify partial target columns in SQL "
                                    + "(INSERT INTO ... (col1, ...)) or DataStream (setPartialUpdateColumns(...)).",
                            tableInfo.getTablePath(), currentFieldCount, plannedFieldCount));
        }
    }

    @Override
    CompletableFuture<?> writeRow(OperationType opType, InternalRow internalRow) {
        if (opType == OperationType.RETRACT) {
            if (!retractEnabled) {
                throw new UnsupportedOperationException(
                        "Received RETRACT operation without sink.enable-retract enabled.");
            }
            CompletableFuture<RetractResult> future = upsertWriter.retract(internalRow);
            return reportOffset(future, RetractResult::getBucket, RetractResult::getLogEndOffset);
        } else if (opType == OperationType.UPSERT) {
            CompletableFuture<UpsertResult> future = upsertWriter.upsert(internalRow);
            return reportOffset(future, UpsertResult::getBucket, UpsertResult::getLogEndOffset);
        } else if (opType == OperationType.DELETE) {
            CompletableFuture<DeleteResult> future = upsertWriter.delete(internalRow);
            return reportOffset(future, DeleteResult::getBucket, DeleteResult::getLogEndOffset);
        } else {
            throw new UnsupportedOperationException("Unsupported operation type: " + opType);
        }
    }

    private <T> CompletableFuture<?> reportOffset(
            CompletableFuture<T> future,
            Function<T, TableBucket> bucket,
            ToLongFunction<T> logEndOffset) {
        if (offsetReporter == null) {
            return future;
        }
        return future.thenAccept(
                result -> {
                    TableBucket resultBucket = bucket.apply(result);
                    long resultOffset = logEndOffset.applyAsLong(result);
                    if (resultBucket != null && resultOffset >= 0) {
                        offsetReporter.reportOffset(resultBucket, resultOffset);
                    }
                });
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
