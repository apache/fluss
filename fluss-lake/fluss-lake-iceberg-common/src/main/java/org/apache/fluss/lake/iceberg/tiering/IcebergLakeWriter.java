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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.lake.iceberg.maintenance.IcebergRewriteDataFiles;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.iceberg.tiering.writer.AppendOnlyTaskWriter;
import org.apache.fluss.lake.iceberg.tiering.writer.DeletionVectorTaskWriter;
import org.apache.fluss.lake.iceberg.tiering.writer.DeltaTaskWriter;
import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.lake.iceberg.utils.IcebergUtils;
import org.apache.fluss.lake.writer.DuplicatePrimaryKeyException;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.LogRecord;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.TaskWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory.compactionTargetSize;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;

/** Implementation of {@link LakeWriter} for Iceberg. */
public class IcebergLakeWriter implements LakeWriter<IcebergWriteResult> {

    protected static final Logger LOG = LoggerFactory.getLogger(IcebergLakeWriter.class);

    private final Catalog icebergCatalog;
    private final Table icebergTable;
    private final RecordWriter recordWriter;

    @Nullable private final ExecutorService compactionExecutor;
    @Nullable private CompletableFuture<RewriteDataFileResult> compactionFuture;

    public IcebergLakeWriter(
            IcebergCatalogProvider icebergCatalogProvider, WriterInitContext writerInitContext)
            throws IOException {
        this.icebergCatalog = icebergCatalogProvider.get();
        try {
            this.icebergTable = getTable(writerInitContext.tableInfo().getLakeTablePath());
            IcebergPartitionSpecValidator.validate(
                    icebergTable.schema(), icebergTable.spec(), writerInitContext.tableInfo());
            this.recordWriter = createRecordWriter(writerInitContext);
        } catch (IOException | RuntimeException e) {
            if (icebergCatalog instanceof AutoCloseable) {
                IOUtils.closeQuietly((AutoCloseable) icebergCatalog);
            }
            throw e;
        }

        TableConfig tableConfig = writerInitContext.tableInfo().getTableConfig();
        boolean autoCompaction = tableConfig.isDataLakeAutoCompaction();
        boolean isLegacyTable = IcebergUtils.isLegacyTable(icebergTable.schema());
        if (autoCompaction && isLegacyTable) {
            this.compactionExecutor =
                    Executors.newSingleThreadExecutor(
                            new ExecutorThreadFactory(
                                    "iceberg-compact-" + writerInitContext.tableBucket()));
            scheduleCompaction(writerInitContext);
        } else {
            if (autoCompaction && !tableConfig.isDeletionVectorsEnabled()) {
                LOG.warn(
                        "Table {} has '{}' enabled, but tiering-managed compaction is not supported "
                                + "for clean-schema Iceberg tables without deletion vectors. Please use "
                                + "external Iceberg compaction for this table.",
                        writerInitContext.tablePath(),
                        ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION.key());
            }
            this.compactionExecutor = null;
        }
    }

    private RecordWriter createRecordWriter(WriterInitContext writerInitContext) {
        if (writerInitContext.tableInfo().getTableConfig().isDeletionVectorsEnabled()) {
            return DeletionVectorTaskWriter.create(icebergTable, writerInitContext);
        }
        List<Integer> equalityFieldIds =
                new ArrayList<>(icebergTable.schema().identifierFieldIds());
        TaskWriter<Record> taskWriter =
                TaskWriterFactory.createTaskWriter(
                        icebergTable,
                        writerInitContext.partition(),
                        writerInitContext.tableBucket().getBucket());
        if (equalityFieldIds.isEmpty()) {
            return new AppendOnlyTaskWriter(icebergTable, writerInitContext, taskWriter);
        } else {
            return new DeltaTaskWriter(icebergTable, writerInitContext, taskWriter);
        }
    }

    @Override
    public void write(LogRecord record) throws IOException {
        try {
            recordWriter.write(record);
        } catch (Exception e) {
            throw new IOException("Failed to write Fluss record to Iceberg.", e);
        }
    }

    @Override
    public void writePositionDeletes(String dataFile, PrimitiveIterator.OfLong positions)
            throws IOException {
        recordWriter.writePositionDeletes(dataFile, positions);
    }

    @Override
    public IcebergWriteResult complete() throws IOException {
        try {
            IcebergWriteResult result = recordWriter.complete();
            if (compactionFuture != null) {
                return result.withRewriteDataFileResult(compactionFuture.get());
            }
            return result;
        } catch (TableNoLongerTierableException | DuplicatePrimaryKeyException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to complete Iceberg write.", e);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            if (compactionFuture != null && !compactionFuture.isDone()) {
                compactionFuture.cancel(true);
            }

            if (compactionExecutor != null) {
                compactionExecutor.shutdown();
                if (!compactionExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                    LOG.warn("Fail to close compactionExecutor.");
                }
            }

            IOUtils.closeAll(
                    recordWriter,
                    icebergCatalog instanceof AutoCloseable
                            ? (AutoCloseable) icebergCatalog
                            : null);
        } catch (Exception e) {
            throw new IOException("Failed to close IcebergLakeWriter.", e);
        }
    }

    private Table getTable(TablePath tablePath) throws IOException {
        try {
            return icebergCatalog.loadTable(toIceberg(tablePath));
        } catch (Exception e) {
            throw new IOException("Failed to get table " + tablePath + " in Iceberg.", e);
        }
    }

    private void scheduleCompaction(WriterInitContext writerInitContext) {
        compactionFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                Table table = icebergTable;
                                IcebergRewriteDataFiles rewriter =
                                        new IcebergRewriteDataFiles(
                                                        table,
                                                        writerInitContext.partition(),
                                                        writerInitContext.tableBucket())
                                                .targetSizeInBytes(compactionTargetSize(table));
                                return rewriter.execute();
                            } catch (Exception e) {
                                LOG.info("Fail to compact iceberg data files.", e);
                                // Swallow and return null to avoid failing the write path
                                return null;
                            }
                        },
                        compactionExecutor);
    }
}
