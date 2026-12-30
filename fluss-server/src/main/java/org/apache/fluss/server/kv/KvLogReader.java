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

package org.apache.fluss.server.kv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecordReadContext;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.function.ThrowingConsumer;

import java.io.File;

/** Reads the log of a KV tablet, from the remote log where the local log no longer has it. */
@Internal
public class KvLogReader {

    private final LogTablet logTablet;
    private final RemoteLogManager remoteLogManager;
    private final SchemaGetter schemaGetter;
    private final LogFormat logFormat;
    private final KvKeyLayout keyLayout;
    private final int maxFetchSize;
    private final int remoteLogPrefetchNum;
    private final int remoteLogDownloadThreads;

    public KvLogReader(
            LogTablet logTablet,
            RemoteLogManager remoteLogManager,
            SchemaGetter schemaGetter,
            TableConfig tableConfig,
            int maxFetchSize,
            int remoteLogPrefetchNum,
            int remoteLogDownloadThreads) {
        this.logTablet = logTablet;
        this.remoteLogManager = remoteLogManager;
        this.schemaGetter = schemaGetter;
        this.logFormat = tableConfig.getLogFormat();
        this.keyLayout = tableConfig.getKvKeyLayout();
        this.maxFetchSize = maxFetchSize;
        this.remoteLogPrefetchNum = remoteLogPrefetchNum;
        this.remoteLogDownloadThreads = remoteLogDownloadThreads;
    }

    /** Creates the context to read the records of the batches as rows of the given schema. */
    public LogRecordReadContext createReadContext(int schemaId) {
        SchemaGetter walSchemas =
                keyLayout == KvKeyLayout.NAMESPACED
                        ? SystemKvCodec.walSchemaGetter(schemaGetter)
                        : schemaGetter;
        RowType walRowType = walSchemas.getSchema(schemaId).getRowType();
        if (logFormat == LogFormat.ARROW) {
            return LogRecordReadContext.createArrowReadContext(walRowType, schemaId, walSchemas);
        } else if (logFormat == LogFormat.COMPACTED) {
            return LogRecordReadContext.createCompactedRowReadContext(
                    walRowType, schemaId, walSchemas);
        } else {
            throw new UnsupportedOperationException("Unsupported log format: " + logFormat);
        }
    }

    /**
     * Reads the batches from {@code startOffset} up to {@code endOffset} or the end of the log.
     * They can reach beyond this range.
     *
     * @param tempDir where to download remote log segments
     * @return the next log offset after the last batch
     */
    public long readBatches(
            long startOffset,
            long endOffset,
            FetchIsolation fetchIsolation,
            File tempDir,
            ThrowingConsumer<LogRecordBatch, Exception> batchConsumer)
            throws Exception {
        try (RemoteLogFetcher remoteLogFetcher =
                new RemoteLogFetcher(
                        remoteLogManager,
                        logTablet.getTableBucket(),
                        tempDir,
                        remoteLogPrefetchNum,
                        remoteLogDownloadThreads)) {
            long nextFetchOffset = startOffset;
            while (nextFetchOffset < endOffset) {
                long localLogStartOffset = logTablet.localLogStartOffset();
                final Iterable<LogRecordBatch> batches;
                if (nextFetchOffset < localLogStartOffset) {
                    batches =
                            remoteLogFetcher.fetch(
                                    nextFetchOffset, Math.min(localLogStartOffset, endOffset));
                } else {
                    LogRecords logRecords =
                            logTablet
                                    .read(
                                            nextFetchOffset,
                                            maxFetchSize,
                                            fetchIsolation,
                                            true,
                                            null,
                                            null)
                                    .getRecords();
                    if (logRecords == MemoryLogRecords.EMPTY) {
                        break;
                    }
                    batches = logRecords.batches();
                }

                for (LogRecordBatch logRecordBatch : batches) {
                    batchConsumer.accept(logRecordBatch);
                    nextFetchOffset = logRecordBatch.nextLogOffset();
                }
            }
            return nextFetchOffset;
        }
    }
}
