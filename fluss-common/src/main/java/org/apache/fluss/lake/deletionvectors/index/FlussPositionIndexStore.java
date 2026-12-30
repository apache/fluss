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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.BucketDelta;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.FileUtils;

import javax.annotation.Nullable;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;

import static org.apache.fluss.fs.utils.FileSystemUtils.copyToLocal;
import static org.apache.fluss.fs.utils.FileSystemUtils.deleteOrThrow;
import static org.apache.fluss.fs.utils.FileSystemUtils.readBytes;

/**
 * A {@link PositionIndexStore} that keeps its files under {@code rowPos/} in the table's remote
 * lake directory. Each file is written once, under a name no other writer uses, so reading and
 * writing a delta never rename, lock or list files.
 *
 * <p>It delegates checkpoints to {@link IndexCheckpointStore}; {@link IndexLayout} has every path.
 */
@Internal
public final class FlussPositionIndexStore implements PositionIndexStore {

    private final IndexLayout layout;
    // null to use the JVM's temporary directory
    @Nullable private final File localTmpDir;
    private final IndexCheckpointStore checkpoints;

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
        this.layout = new IndexLayout(lakeTableDir);
        this.localTmpDir = localTmpDir;
        this.checkpoints = new IndexCheckpointStore(layout);
    }

    @Override
    public StagedBucketWriter stageBucket(TableBucket bucket, long baseSnapshotId)
            throws IOException {
        long stageId = randomId();
        return new FsStagedBucketWriter(
                bucket,
                baseSnapshotId,
                stageId,
                createTempDirectory(localTmpDir, "fluss-pkidx-stage-"),
                layout.stageDir(stageId));
    }

    @Override
    public IndexDeltaWriter newDelta(PositionIndexDeltaBase base) {
        return new FsIndexDeltaWriter(
                layout, localTmpDir, randomId(), base.getSnapshotId(), base.getMaxFileId());
    }

    @Override
    public RowPosDeltaManifest readDeltaManifest(String manifest) throws IOException {
        return readDeltaManifest(
                layout.deltaManifestPath(layout.parseAndValidateDeltaId(manifest)));
    }

    @Override
    public LocalBucketDelta downloadBucket(
            RegisteredIndexDelta registeredDelta, TableBucket bucket, File localDir)
            throws IOException {
        long deltaId = layout.parseAndValidateDeltaId(registeredDelta.getManifest());
        RowPosDeltaManifest delta;
        try {
            delta = readDeltaManifest(layout.deltaManifestPath(deltaId));
        } catch (FileNotFoundException e) {
            throw new IOException(
                    "Index delta of " + registeredDelta + " is gone (dropped, or never complete).",
                    e);
        }
        // The coordinator registers a delta on the base its manifest names, so the two differ
        // only if the registration names the wrong delta.
        if (delta.getBaseSnapshotId() != registeredDelta.getParentSnapshotId()) {
            throw new IOException(
                    String.format(
                            "Index delta of %s applies to snapshot %s, not to %s.",
                            registeredDelta,
                            delta.getBaseSnapshotId(),
                            registeredDelta.getParentSnapshotId()));
        }
        if (!delta.touches(bucket)) {
            return LocalBucketDelta.EMPTY;
        }
        FsPath manifest = layout.partitionManifestPath(deltaId, bucket.getPartitionId());
        BucketDelta part =
                parse(manifest, RowPosPartitionManifest::fromJsonBytes)
                        .getBuckets()
                        .get(bucket.getBucket());
        if (part == null) {
            throw new IOException(
                    String.format("%s does not list bucket %s.", manifest, bucket.getBucket()));
        }
        if (part.getSsts().isEmpty()) {
            return new LocalBucketDelta(
                    null, Collections.emptyList(), part.getAddedFiles(), part.getRemovedFiles());
        }
        FsPath bucketDir = layout.bucketDir(deltaId, bucket);
        File dir = createTempDirectory(localDir, "fluss-pkidx-delta-");
        try {
            List<String> localSsts = new ArrayList<>();
            for (SstFileEntry f : part.getSsts()) {
                File target = new File(dir, f.getFileName());
                copyToLocal(new FsPath(bucketDir, f.getFileName()), target); // throws if gone
                localSsts.add(target.getPath());
            }
            return new LocalBucketDelta(
                    dir, localSsts, part.getAddedFiles(), part.getRemovedFiles());
        } catch (IOException | RuntimeException e) {
            FileUtils.deleteDirectoryQuietly(dir);
            throw e;
        }
    }

    @Override
    public void deleteStaged(StagedBucketDelta staged) throws IOException {
        deleteOrThrow(layout.stageDir(staged.getStageId()), true);
    }

    @Override
    public void deleteDelta(String manifest) throws IOException {
        long deltaId = layout.parseAndValidateDeltaId(manifest);
        // A reader fails on a delta without its manifest instead of reading part of it.
        deleteOrThrow(layout.deltaManifestPath(deltaId), false);
        deleteOrThrow(layout.deltaDir(deltaId), true);
    }

    @Override
    public void deleteDroppedDeltas(
            Collection<String> droppedDeltaManifests, Collection<String> keptDeltaManifests)
            throws IOException {
        Set<FsPath> ssts = new HashSet<>();
        IOException failure = null;
        for (String manifest : droppedDeltaManifests) {
            try {
                Set<FsPath> sstsOfDelta = checkpoints.listSsts(manifest);
                deleteDelta(manifest);
                // A leader can still reuse the SSTs of a delta that couldn't be deleted.
                ssts.addAll(sstsOfDelta);
            } catch (IOException e) {
                failure = ExceptionUtils.firstOrSuppressed(e, failure);
            }
        }
        try {
            checkpoints.deleteUnusedSsts(ssts, keptDeltaManifests);
        } catch (IOException e) {
            failure = ExceptionUtils.firstOrSuppressed(e, failure);
        }
        if (failure != null) {
            throw failure;
        }
    }

    @Override
    @Nullable
    public IndexCheckpoint getCheckpoint(TableBucket bucket, RegisteredIndexDelta registeredDelta)
            throws IOException {
        return checkpoints.getCheckpoint(bucket, registeredDelta);
    }

    @Override
    public LocalBucketCheckpoint readCheckpoint(IndexCheckpoint checkpoint, File localDir)
            throws IOException {
        return checkpoints.readCheckpoint(checkpoint, localDir);
    }

    @Override
    @Nullable
    public IndexCheckpoint writeCheckpoint(
            RegisteredIndexDelta registeredDelta,
            TableBucket bucket,
            LocalBucketCheckpoint checkpoint,
            @Nullable IndexCheckpoint previousCheckpoint)
            throws IOException {
        return checkpoints.writeCheckpoint(registeredDelta, bucket, checkpoint, previousCheckpoint);
    }

    /** Creates a local directory for temporary files, under {@code parent} if it is not null. */
    static File createTempDirectory(@Nullable File parent, String prefix) throws IOException {
        if (parent == null) {
            return Files.createTempDirectory(prefix).toFile();
        }
        Files.createDirectories(parent.toPath());
        return Files.createTempDirectory(parent.toPath(), prefix).toFile();
    }

    /**
     * Reads the delta manifest at {@code path}.
     *
     * @throws FileNotFoundException if the manifest does not exist
     */
    private static RowPosDeltaManifest readDeltaManifest(FsPath path) throws IOException {
        return parse(path, RowPosDeltaManifest::fromJsonBytes);
    }

    /**
     * Reads and parses the file at {@code path}, and names the file if it cannot be parsed, such as
     * when this release cannot read its format version.
     */
    private static <T> T parse(FsPath path, Function<byte[], T> parser) throws IOException {
        byte[] bytes = readBytes(path);
        try {
            return parser.apply(bytes);
        } catch (RuntimeException e) {
            throw new IOException(String.format("Failed to read %s.", path), e);
        }
    }

    private static long randomId() {
        return ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
    }
}
