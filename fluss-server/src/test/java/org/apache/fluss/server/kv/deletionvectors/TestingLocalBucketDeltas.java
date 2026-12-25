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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.FlussPositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.deletionvectors.index.TestingRegisteredIndexDeltas;
import org.apache.fluss.metadata.TableBucket;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;

/** Writes, registers and downloads the index deltas of one bucket. */
final class TestingLocalBucketDeltas {

    private final TableBucket bucket;
    private final File dir;
    private final PositionIndexStore store;
    private final TestingRegisteredIndexDeltas registeredDeltas;

    TestingLocalBucketDeltas(TableBucket bucket, File dir) {
        this.bucket = bucket;
        this.dir = dir;
        this.store = new FlussPositionIndexStore(new FsPath(new File(dir, "lake").toURI()), dir);
        this.registeredDeltas = new TestingRegisteredIndexDeltas(store);
    }

    /**
     * Returns the delta of the next snapshot.
     *
     * @param rows the new positions of keys, or null for deleted keys. The file id of a position is
     *     the index of its data file in {@code addedFiles}
     */
    LocalBucketDelta next(
            SortedMap<String, FilePos> rows, List<String> addedFiles, List<String> removedFiles)
            throws IOException {
        try (StagedBucketWriter writer =
                store.stageBucket(bucket, registeredDeltas.lastSnapshotId())) {
            for (Map.Entry<String, FilePos> row : rows.entrySet()) {
                byte[] key = row.getKey().getBytes(StandardCharsets.UTF_8);
                if (row.getValue() == null) {
                    writer.delete(key);
                } else {
                    writer.put(key, row.getValue());
                }
            }
            for (int i = 0; i < addedFiles.size(); i++) {
                writer.addFile(i, addedFiles.get(i));
            }
            removedFiles.forEach(writer::removeFile);
            return store.downloadBucket(
                    registeredDeltas.append(registeredDeltas.writeDelta(writer.finish())),
                    bucket,
                    new File(dir, "downloads"));
        }
    }
}
