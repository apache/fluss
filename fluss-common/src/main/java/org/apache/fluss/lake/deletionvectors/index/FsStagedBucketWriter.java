/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.metadata.TableBucket;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.deletionvectors.index.IndexLayout.STAGED_FORMAT_VERSION;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Writes a staged bucket part. Deletes are stored as empty values, which no encoded position is,
 * because publishing reads the staged SSTs back and RocksDB's SST reader skips tombstones.
 */
final class FsStagedBucketWriter implements StagedBucketWriter {
    private static final byte[] DELETED = new byte[0];

    private final TableBucket bucket;
    private final long baseSnapshotId;
    private final long stageId;
    private final RollingSstWriter ssts;
    private final Map<Long, String> files = new HashMap<>();
    private final List<String> removedFiles = new ArrayList<>();

    FsStagedBucketWriter(
            TableBucket bucket, long baseSnapshotId, long stageId, File localDir, FsPath dir) {
        this.bucket = bucket;
        this.baseSnapshotId = baseSnapshotId;
        this.stageId = stageId;
        this.ssts = new RollingSstWriter(localDir, dir);
    }

    @Override
    public void put(byte[] key, FilePos pos) throws IOException {
        ssts.put(key, pos.encode());
    }

    @Override
    public void delete(byte[] key) throws IOException {
        ssts.put(key, DELETED);
    }

    @Override
    public void addFile(long fileId, String fileName) {
        checkArgument(
                files.putIfAbsent(fileId, fileName) == null,
                "File id %s of %s is added twice.",
                fileId,
                bucket);
    }

    @Override
    public void removeFile(String fileName) {
        removedFiles.add(fileName);
    }

    @Override
    public StagedBucketDelta finish() throws IOException {
        return new StagedBucketDelta(
                bucket,
                baseSnapshotId,
                stageId,
                STAGED_FORMAT_VERSION,
                ssts.finish(),
                files,
                removedFiles);
    }

    @Override
    public void close() {
        ssts.close();
    }
}
