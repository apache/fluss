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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.RowPosSstIndex;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.Longs;

import javax.annotation.Nullable;

/**
 * The paths, names and format versions of the files of a {@link FlussPositionIndexStore}:
 *
 * <pre>
 * rowPos/{changeId}/_STARTED                            start time, written first
 * rowPos/{changeId}/[{partitionId}/]rowpos.manifest     manifest per partition
 * rowPos/{changeId}/[{partitionId}/]{bucket}/sst_N.sst  key -> varint(fileId) varint(position)
 * rowPos/{changeId}/recovery.manifest                   written last
 * rowPos/{stagingId}/_STARTED
 * rowPos/{stagingId}/[{partitionId}/]{bucket}/{prefix}sst_N.sst  key -> position, empty if deleted
 * </pre>
 *
 * <p>Change ids are random, so a lake snapshot id that is reused never names two changes. The
 * format version of a change's SSTs is in {@code _STARTED} until a manifest lists them; from then
 * on the manifest records it.
 */
final class IndexLayout {

    static final String ROW_POS_DIR = "rowPos";
    /** The first file written to a change directory. It holds the start time of the change. */
    static final String CHANGE_STARTED = "_STARTED";

    // The format version written to _STARTED. It applies to the change's SSTs until a manifest
    // lists them.
    static final int CHANGE_VERSION = 1;

    final FsPath lakeTableDir;

    IndexLayout(FsPath lakeTableDir) {
        this.lakeTableDir = lakeTableDir;
    }

    /** Returns a path under the table's remote lake directory. */
    FsPath path(String relative) {
        return new FsPath(lakeTableDir, relative);
    }

    FsPath changeDir(long changeId) {
        return new FsPath(lakeTableDir, ROW_POS_DIR + "/" + changeId);
    }

    FsPath changeDir(long changeId, @Nullable Long partitionId) {
        return partitionId == null
                ? changeDir(changeId)
                : new FsPath(changeDir(changeId), String.valueOf(partitionId));
    }

    FsPath manifestPath(long changeId, @Nullable Long partitionId) {
        return new FsPath(changeDir(changeId, partitionId), RowPosSstIndex.MANIFEST_FILE);
    }

    FsPath recoveryManifestPath(long changeId) {
        return new FsPath(changeDir(changeId), RecoveryManifest.FILE_NAME);
    }

    FsPath bucketDir(long changeId, TableBucket bucket) {
        return new FsPath(
                changeDir(changeId, bucket.getPartitionId()), String.valueOf(bucket.getBucket()));
    }

    /**
     * Returns the change id of the recovery manifest at {@code manifest}.
     *
     * @throws IllegalArgumentException if {@code manifest} is not a recovery manifest of this
     *     store, such as one of another table
     */
    long changeIdOf(String manifest) {
        FsPath path = new FsPath(manifest);
        FsPath dir = path.getParent();
        Long changeId = dir == null ? null : Longs.tryParse(dir.getName());
        if (changeId == null
                || !RecoveryManifest.FILE_NAME.equals(path.getName())
                || !recoveryManifestPath(changeId).equals(path)) {
            throw new IllegalArgumentException(
                    String.format(
                            "%s is not a recovery manifest of the position index under %s.",
                            manifest, path(ROW_POS_DIR)));
        }
        return changeId;
    }
}
