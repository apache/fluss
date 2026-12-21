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

/**
 * The paths of the files of a {@link FlussPositionIndexStore}:
 *
 * <pre>
 * rowPos/staging/{stageId}/sst_N.sst                          key -> position, empty if deleted
 * rowPos/deltas/{deltaId}/[{partitionId}/]{bucket}/sst_N.sst  key -> varint(fileId) varint(pos)
 * rowPos/deltas/{deltaId}/[{partitionId}/]rowpos.manifest     manifest per partition
 * rowPos/deltas/{deltaId}/rowpos-delta.manifest               written last
 * rowPos/checkpoints/[{partitionId}/]{bucket}/{deltaId}/      the bucket's index at the
 *                                                             registration of the delta:
 *                                                             {attempt}.sst per writer attempt,
 *                                                             and rowpos-checkpoint.manifest,
 *                                                             written last
 * </pre>
 *
 * <p>Stage and delta ids are random, so a retry never writes to the directory of an earlier
 * attempt, and a lake snapshot id that is reused never names two deltas.
 */
final class IndexLayout {

    private static final String ROW_POS_DIR = "rowPos";
    private static final String CHECKPOINTS_DIR = "checkpoints";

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
        long deltaId = parseAndValidateDeltaId(deltaManifest);
        Long partitionId = bucket.getPartitionId();
        String partition = partitionId == null ? "" : partitionId + "/";
        return new FsPath(
                rowPosDir, CHECKPOINTS_DIR + "/" + partition + bucket.getBucket() + "/" + deltaId);
    }

    FsPath deltaManifestPath(long deltaId) {
        return new FsPath(deltaDir(deltaId), RowPosDeltaManifest.FILE_NAME);
    }

    FsPath partitionManifestPath(long deltaId, @Nullable Long partitionId) {
        return new FsPath(partitionDir(deltaId, partitionId), RowPosPartitionManifest.FILE_NAME);
    }

    FsPath bucketDir(long deltaId, TableBucket bucket) {
        return new FsPath(
                partitionDir(deltaId, bucket.getPartitionId()), String.valueOf(bucket.getBucket()));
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

    private FsPath partitionDir(long deltaId, @Nullable Long partitionId) {
        return partitionId == null
                ? deltaDir(deltaId)
                : new FsPath(deltaDir(deltaId), String.valueOf(partitionId));
    }
}
