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
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.Longs;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * The paths of the files of a {@link FlussPositionIndexStore}:
 *
 * <pre>
 * rowPos/staging/{stageId}/sst_N.sst                          key -> position, empty if deleted
 * rowPos/deltas/{deltaId}/[{partitionId}/]{bucket}/sst_N.sst  key -> varint(fileId) varint(pos)
 * rowPos/deltas/{deltaId}/[{partitionId}/]rowpos.manifest     manifest per partition
 * rowPos/deltas/{deltaId}/rowpos-delta.manifest               written last
 * rowPos/deltas/{deltaId}/checkpoints/[{partitionId}/]{bucket}/
 *     {uuid}                                                  a RocksDB file other than an SST
 *     rowpos-checkpoint.manifest                              written after the files it lists
 * rowPos/deltas/{deltaId}/retired/{uuid}                      a retirement record
 * rowPos/shared/[{partitionId}/]{bucket}/{uuid}               an SST of one or more checkpoints
 * </pre>
 *
 * <p>Stage and delta ids are random, so a retry never writes to the directory of an earlier
 * attempt, and a lake snapshot id that is reused never names two deltas.
 */
final class IndexLayout {

    private static final String ROW_POS_DIR = "rowPos";
    private static final String CHECKPOINTS_DIR = "checkpoints";
    private static final String RETIRED_DIR = "retired";
    private static final String SHARED_DIR = "shared";

    /** The format version of staged SSTs, which the staged part records. */
    static final int STAGED_FORMAT_VERSION = 1;

    private final FsPath rowPosDir;

    IndexLayout(FsPath lakeTableDir) {
        this.rowPosDir = new FsPath(lakeTableDir, ROW_POS_DIR);
    }

    FsPath stageDir(long stageId) {
        return new FsPath(rowPosDir, "staging/" + stageId);
    }

    FsPath deltaDir(long deltaId) {
        return new FsPath(rowPosDir, "deltas/" + deltaId);
    }

    /**
     * The directory of a bucket's checkpoint at the registration of the delta whose manifest is at
     * {@code deltaManifest}.
     *
     * @throws IllegalArgumentException if {@code deltaManifest} is not a delta manifest of this
     *     store
     */
    FsPath checkpointDir(TableBucket bucket, String deltaManifest) {
        FsPath deltaDir = deltaDir(parseAndValidateDeltaId(deltaManifest));
        return bucketDir(new FsPath(deltaDir, CHECKPOINTS_DIR), bucket);
    }

    /** The directory of the {@link RetiredSsts} of a delta's checkpoints. */
    FsPath retiredDir(String deltaManifest) {
        return new FsPath(deltaDir(parseAndValidateDeltaId(deltaManifest)), RETIRED_DIR);
    }

    /** The directory of the SSTs that the checkpoints of a bucket can share. */
    FsPath sharedDir(TableBucket bucket) {
        return bucketDir(new FsPath(rowPosDir, SHARED_DIR), bucket);
    }

    FsPath deltaManifestPath(long deltaId) {
        return new FsPath(deltaDir(deltaId), RowPosDeltaManifest.FILE_NAME);
    }

    FsPath partitionManifestPath(long deltaId, @Nullable Long partitionId) {
        return new FsPath(partitionDir(deltaId, partitionId), RowPosPartitionManifest.FILE_NAME);
    }

    FsPath bucketDir(long deltaId, TableBucket bucket) {
        return bucketDir(deltaDir(deltaId), bucket);
    }

    /**
     * Returns the delta id of the delta manifest at {@code manifest}.
     *
     * @throws IllegalArgumentException if {@code manifest} is not a delta manifest of this store,
     *     such as one of another table
     */
    long parseAndValidateDeltaId(String manifest) {
        FsPath path = new FsPath(manifest);
        FsPath dir = path.getParent();
        Long deltaId = dir == null ? null : Longs.tryParse(dir.getName());
        if (deltaId == null || !deltaManifestPath(deltaId).equals(path)) {
            throw new IllegalArgumentException(
                    String.format(
                            "%s is not a delta manifest of the position index under %s.",
                            manifest, rowPosDir));
        }
        return deltaId;
    }

    /** Returns {@code name}, or throws if it is a path instead of the name of a file. */
    static String checkFileName(String name) {
        checkArgument(
                !name.contains("/") && !name.contains("\\") && !name.contains(":"),
                "Invalid file name: %s",
                name);
        return name;
    }

    private static FsPath bucketDir(FsPath parent, TableBucket bucket) {
        Long partitionId = bucket.getPartitionId();
        String partition = partitionId == null ? "" : partitionId + "/";
        return new FsPath(parent, partition + bucket.getBucket());
    }

    private FsPath partitionDir(long deltaId, @Nullable Long partitionId) {
        return partitionId == null
                ? deltaDir(deltaId)
                : new FsPath(deltaDir(deltaId), String.valueOf(partitionId));
    }
}
