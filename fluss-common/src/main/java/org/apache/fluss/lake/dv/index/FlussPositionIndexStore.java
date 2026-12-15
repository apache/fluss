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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.Iterator;
import java.util.Map;

/**
 * A {@link PositionIndexStore} that keeps its files under {@code rowPos/} in the table's remote
 * lake directory. Each file is written once, under a name no other writer uses, so reading and
 * writing a change never rename, lock or list files.
 */
@Internal
public final class FlussPositionIndexStore implements PositionIndexStore {

    private final IndexChangeWriter writer;
    private final IndexChangeReader reader;

    /** Creates the store under the table's remote lake directory. */
    public FlussPositionIndexStore(FsPath lakeTableDir) {
        this(lakeTableDir, null);
    }

    /**
     * Creates the store under the table's remote lake directory.
     *
     * @param localTmpDir the directory for local temporary files, or null to use the JVM's
     *     temporary directory
     */
    public FlussPositionIndexStore(FsPath lakeTableDir, @Nullable File localTmpDir) {
        this(lakeTableDir, localTmpDir, SystemClock.getInstance());
    }

    @VisibleForTesting
    FlussPositionIndexStore(FsPath lakeTableDir, @Nullable File localTmpDir, Clock clock) {
        IndexLayout layout = new IndexLayout(lakeTableDir);
        this.writer = new IndexChangeWriter(layout, localTmpDir, clock);
        this.reader = new IndexChangeReader(layout);
    }

    // ------------------------------------------------------------------------------------------
    // Writing
    // ------------------------------------------------------------------------------------------

    @Override
    public BucketPart writeBucket(
            long changeId, TableBucket bucket, Iterator<Map.Entry<byte[], FilePos>> entries)
            throws IOException {
        return writer.writeBucket(changeId, bucket, entries);
    }

    @Override
    public StagedPartWriter stageBucket(
            long stagingId, TableBucket bucket, String namePrefix, @Nullable File localDir)
            throws IOException {
        return writer.stageBucket(stagingId, bucket, namePrefix, localDir);
    }

    @Override
    public BucketPart publishStaged(
            long stagingId,
            long changeId,
            TableBucket bucket,
            BucketPart staged,
            Map<Long, Long> newIds)
            throws IOException {
        return writer.publishStaged(stagingId, changeId, bucket, staged, newIds);
    }

    @Override
    public LakeIndexRegistration commitChange(
            long changeId,
            long baseSnapshotId,
            long maxFileId,
            Map<TableBucket, BucketChange> buckets)
            throws IOException {
        return writer.commitChange(changeId, baseSnapshotId, maxFileId, buckets);
    }

    @Override
    public RecoveryManifest readRecoveryManifest(String manifest) throws IOException {
        return reader.readRecoveryManifest(manifest);
    }

    @Override
    public void deleteChange(long changeId) throws IOException {
        writer.deleteChange(changeId);
    }

    // ------------------------------------------------------------------------------------------
    // Reading
    // ------------------------------------------------------------------------------------------

    @Override
    public BucketData readChange(ChainEntry entry, TableBucket bucket, File localDir)
            throws IOException {
        return reader.readChange(entry, bucket, localDir);
    }
}
