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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.FileLogRecords;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.utils.AbstractIterator;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Iterator;

/**
 * {@link RemoteCompletedFetch} is a {@link CompletedFetch} that represents a completed fetch that
 * the log records are fetched from remote log storage.
 */
@Internal
class RemoteCompletedFetch extends CompletedFetch {

    private final FileLogRecords fileLogRecords;

    // recycle to clean up the fetched remote log files and increment the prefetch semaphore
    private final Runnable recycleCallback;

    RemoteCompletedFetch(
            TableBucket tableBucket,
            TablePath tablePath,
            FileLogRecords fileLogRecords,
            long highWatermark,
            @Nullable Long readBoundary,
            LogRecordReadContext readContext,
            LogScannerStatus logScannerStatus,
            boolean isCheckCrc,
            long fetchOffset,
            Runnable recycleCallback) {
        super(
                tableBucket,
                tablePath,
                ApiError.NONE,
                fileLogRecords.sizeInBytes(),
                highWatermark,
                readBoundary != null
                        ? visibleBatches(fileLogRecords, readBoundary)
                        : fileLogRecords.batches().iterator(),
                readContext,
                logScannerStatus,
                isCheckCrc,
                fetchOffset,
                CompletedFetch.NO_FILTERED_END_OFFSET);
        this.fileLogRecords = fileLogRecords;
        this.recycleCallback = recycleCallback;
    }

    private static Iterator<LogRecordBatch> visibleBatches(
            FileLogRecords records, long readBoundary) {
        Iterator<? extends LogRecordBatch> batches = records.batches().iterator();
        return new AbstractIterator<LogRecordBatch>() {
            @Override
            protected LogRecordBatch makeNext() {
                if (batches.hasNext()) {
                    LogRecordBatch batch = batches.next();
                    // SYNC index progress advances only at complete WAL batch boundaries.
                    if (batch.nextLogOffset() <= readBoundary) {
                        return batch;
                    }
                }
                return allDone();
            }
        };
    }

    @Override
    void drain() {
        super.drain();
        // close file channel only, don't need to flush the file which is very heavy
        try {
            fileLogRecords.closeHandlers();
        } catch (IOException e) {
            LOG.warn("Failed to close file channel for remote log records", e);
        }
        // call recycle to remove the fetched files and increment the prefetch semaphore
        recycleCallback.run();
    }
}
