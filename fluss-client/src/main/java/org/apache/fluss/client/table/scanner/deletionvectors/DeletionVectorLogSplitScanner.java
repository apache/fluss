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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.IOUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

/**
 * Reads the rows of a {@link DeletionVectorLogSplit}, the versions its deletion vector does not
 * hold. It fails if the log expired or the partition was dropped.
 */
@Internal
public final class DeletionVectorLogSplitScanner implements BatchScanner {

    private final Admin admin;
    private final TablePath tablePath;
    private final TableBucket tableBucket;
    private final long endOffset;
    private final DeletionVectorLogFilter logFilter;
    private final LogScanner logScanner;

    private boolean logScanFinished;

    public DeletionVectorLogSplitScanner(
            Admin admin, Table table, DeletionVectorLogSplit split, @Nullable int[] projectedFields)
            throws IOException {
        this.admin = admin;
        this.tablePath = table.getTableInfo().getTablePath();
        this.tableBucket = split.getTableBucket();
        this.endOffset = split.getEndOffset();
        this.logFilter =
                new DeletionVectorLogFilter(
                        tableBucket, split.getStartOffset(), endOffset, split.getDeletionVector());
        this.logScanner = table.newScan().project(projectedFields).createLogScanner();
        try {
            if (tableBucket.getPartitionId() == null) {
                logScanner.subscribe(tableBucket.getBucket(), split.getStartOffset());
            } else {
                logScanner.subscribe(
                        tableBucket.getPartitionId(),
                        tableBucket.getBucket(),
                        split.getStartOffset());
            }
        } catch (RuntimeException e) {
            IOUtils.closeQuietly(logScanner);
            throw e;
        }
    }

    @Nullable
    @Override
    public CloseableIterator<InternalRow> pollBatch(Duration timeout) throws IOException {
        if (logScanFinished) {
            return null;
        }
        ScanRecords scanRecords = logScanner.poll(timeout);
        if (!scanRecords.hasProgress()) {
            checkPartitionExists();
        }
        List<InternalRow> rows = new ArrayList<>();
        for (ScanRecord scanRecord : scanRecords.records(tableBucket)) {
            if (scanRecord.logOffset() >= endOffset) {
                break;
            }
            ChangeType changeType = scanRecord.getChangeType();
            if (logFilter.shouldKeep(scanRecord.logOffset(), changeType)
                    && changeType != ChangeType.DELETE) {
                rows.add(scanRecord.getRow());
            }
        }
        Long consumedUpToOffset = scanRecords.consumedUpToOffset(tableBucket);
        if (consumedUpToOffset != null && consumedUpToOffset >= endOffset) {
            logFilter.validateMaskCoverage();
            logScanFinished = true;
        }
        return CloseableIterator.wrap(rows.iterator());
    }

    /** Fails if the partition was dropped, as the log scanner would wait for its log forever. */
    private void checkPartitionExists() throws IOException {
        Long partitionId = tableBucket.getPartitionId();
        if (partitionId == null) {
            return;
        }
        List<PartitionInfo> partitions;
        try {
            partitions = admin.listPartitionInfos(tablePath).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while listing the partitions.");
        } catch (ExecutionException e) {
            throw new IOException(
                    "Failed to list the partitions of table " + tablePath,
                    ExceptionUtils.stripExecutionException(e));
        }
        if (partitions.stream().noneMatch(info -> info.getPartitionId() == partitionId)) {
            throw new PartitionNotExistException(
                    String.format(
                            "The partition of bucket %s of table %s was dropped while its log was"
                                    + " read. Run the read again.",
                            tableBucket, tablePath));
        }
    }

    @Override
    public void close() throws IOException {
        try {
            logScanner.close();
        } catch (Exception e) {
            throw new IOException("Failed to close the log scanner", e);
        }
    }
}
