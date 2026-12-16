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
import org.apache.fluss.lake.dv.index.PositionIndexStore.BucketData;
import org.apache.fluss.lake.dv.index.PositionIndexStore.ChainEntry;
import org.apache.fluss.metadata.TableBucket;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.Function;

import static org.apache.fluss.lake.dv.index.IndexFiles.download;
import static org.apache.fluss.lake.dv.index.IndexFiles.readBytes;

/** Reads the complete changes of a {@link FlussPositionIndexStore}. */
final class IndexChangeReader {

    private final IndexLayout layout;

    IndexChangeReader(IndexLayout layout) {
        this.layout = layout;
    }

    /** See {@link PositionIndexStore#readChange}. */
    BucketData readChange(ChainEntry entry, TableBucket bucket, File localDir) throws IOException {
        long changeId = layout.changeIdOf(entry.manifest);
        RecoveryManifest recovery;
        try {
            recovery = readRecoveryManifest(layout.recoveryManifestPath(changeId));
        } catch (FileNotFoundException e) {
            throw new IOException(
                    "Index change of " + entry + " is gone (dropped, or never complete).", e);
        }
        // The coordinator registers a change on the base its recovery manifest names, so the two
        // differ only if the registration names the wrong change.
        if (recovery.baseSnapshotId() != entry.parentSnapshotId) {
            throw new IOException(
                    String.format(
                            "Index change of %s applies to snapshot %s, not to %s.",
                            entry, recovery.baseSnapshotId(), entry.parentSnapshotId));
        }
        if (!recovery.touches(bucket)) {
            return BucketData.EMPTY;
        }
        FsPath manifest = layout.manifestPath(changeId, bucket.getPartitionId());
        RowPosSstIndex index = parse(manifest, readBytes(manifest), RowPosSstIndex::fromJsonBytes);
        int b = bucket.getBucket();
        FsPath bucketDir = layout.bucketDir(changeId, bucket);
        List<String> local = new ArrayList<>();
        List<RowPosSstIndex.SstFileEntry> files = index.getFiles(b);
        if (!files.isEmpty()) {
            Files.createDirectories(localDir.toPath());
            for (RowPosSstIndex.SstFileEntry f : files) {
                File target = new File(localDir, f.getFileName());
                download(new FsPath(bucketDir, f.getFileName()), target); // throws if gone
                local.add(target.getPath());
            }
        }
        return new BucketData(
                local,
                new HashMap<>(index.getAddedFiles(b)),
                new ArrayList<>(index.getRemovedFiles(b)));
    }

    /** See {@link PositionIndexStore#readRecoveryManifest}. */
    RecoveryManifest readRecoveryManifest(String manifest) throws IOException {
        return readRecoveryManifest(layout.recoveryManifestPath(layout.changeIdOf(manifest)));
    }

    /**
     * Reads the recovery manifest at {@code path}.
     *
     * @throws FileNotFoundException if the manifest does not exist
     */
    private static RecoveryManifest readRecoveryManifest(FsPath path) throws IOException {
        return parse(path, readBytes(path), RecoveryManifest::fromJsonBytes);
    }

    /**
     * Parses the file at {@code path}, and names the file if it cannot be parsed, such as when its
     * format version is newer than this release reads.
     */
    private static <T> T parse(FsPath path, byte[] bytes, Function<byte[], T> parser)
            throws IOException {
        try {
            return parser.apply(bytes);
        } catch (RuntimeException e) {
            throw new IOException(String.format("Failed to read %s.", path), e);
        }
    }
}
