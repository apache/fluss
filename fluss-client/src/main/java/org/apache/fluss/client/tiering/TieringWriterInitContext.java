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

package org.apache.fluss.client.tiering;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** The implementation of {@link WriterInitContext}. */
public class TieringWriterInitContext implements WriterInitContext {

    private final TablePath tablePath;
    private final TableBucket tableBucket;
    @Nullable private final String partition;
    private final TableInfo tableInfo;
    private final int splitIndex;
    private final long tieringRoundTimestamp;
    private final int bucketCount;
    @Nullable private final String[] ioTmpDirs;
    // only for a table with deletion vectors
    private final long baseSnapshotId;
    @Nullable private final FsPath positionIndexDir;
    @Nullable private final WriterMemoryPool writerMemoryPool;

    /**
     * Creates the context of a lake writer. For a table with deletion vectors, the writer writes a
     * round based on lake snapshot {@code baseSnapshotId}, or -1 for none; other tables pass -1 and
     * no position index directory or memory pool.
     */
    public TieringWriterInitContext(
            TablePath tablePath,
            TableBucket tableBucket,
            @Nullable String partition,
            TableInfo tableInfo,
            int splitIndex,
            long tieringRoundTimestamp,
            @Nullable Integer bucketCount,
            @Nullable String[] ioTmpDirs,
            long baseSnapshotId,
            @Nullable FsPath positionIndexDir,
            @Nullable WriterMemoryPool writerMemoryPool) {
        this.tablePath = tablePath;
        this.tableBucket = tableBucket;
        this.partition = partition;
        this.tableInfo = tableInfo;
        this.splitIndex = splitIndex;
        this.tieringRoundTimestamp = tieringRoundTimestamp;
        this.ioTmpDirs = ioTmpDirs;
        this.baseSnapshotId = baseSnapshotId;
        this.positionIndexDir = positionIndexDir;
        this.writerMemoryPool = writerMemoryPool;
        if (tableBucket.getPartitionId() == null) {
            this.bucketCount = tableInfo.getNumBuckets();
        } else {
            // Writing with a wrong bucket count would silently corrupt the lake table's bucket
            // layout metadata, so a missing per-partition count must fail here.
            this.bucketCount =
                    checkNotNull(
                            bucketCount,
                            "No actual bucket count known for partition %s (id %s) of table %s.",
                            partition,
                            tableBucket.getPartitionId(),
                            tablePath);
        }
    }

    @Override
    public TablePath tablePath() {
        return tablePath;
    }

    @Override
    public TableBucket tableBucket() {
        return tableBucket;
    }

    @Nullable
    @Override
    public String partition() {
        return partition;
    }

    @Override
    public TableInfo tableInfo() {
        return tableInfo;
    }

    @Override
    public int splitIndex() {
        return splitIndex;
    }

    @Override
    public long tieringRoundTimestamp() {
        return tieringRoundTimestamp;
    }

    @Nullable
    @Override
    public String[] ioTmpDirs() {
        return ioTmpDirs;
    }

    @Override
    public int bucketCount() {
        return bucketCount;
    }

    @Override
    public long baseSnapshotId() {
        return baseSnapshotId;
    }

    @Nullable
    @Override
    public FsPath positionIndexDir() {
        return positionIndexDir;
    }

    @Nullable
    @Override
    public WriterMemoryPool writerMemoryPool() {
        return writerMemoryPool;
    }
}
