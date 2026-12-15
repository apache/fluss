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

import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.UnsignedBytes;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/** Builds position index changes in tests and commits them to a {@link PositionIndexStore}. */
public final class TestingPositionIndexChangeBuilder {

    private final PositionIndexStore store;
    // bucket -> key -> position of its live row, null if it has none
    private final Map<TableBucket, TreeMap<byte[], FilePos>> entries = new HashMap<>();
    // bucket -> data file -> its id
    private final Map<TableBucket, Map<String, Long>> fileIds = new HashMap<>();

    public TestingPositionIndexChangeBuilder(PositionIndexStore store) {
        this.store = store;
    }

    /**
     * Adds a bucket to the change, with {@code files} mapping every data file of its puts to its
     * id. A bucket without puts or deletes is left out of the change.
     */
    public TestingPositionIndexChangeBuilder add(TableBucket bucket, Map<String, Long> files) {
        entries.computeIfAbsent(
                bucket, k -> new TreeMap<>(TestingPositionIndexChangeBuilder::compareUnsigned));
        fileIds.computeIfAbsent(bucket, k -> new HashMap<>()).putAll(files);
        return this;
    }

    /** Sets the live row of {@code key} to position {@code pos} of data file {@code file}. */
    public TestingPositionIndexChangeBuilder put(
            TableBucket bucket, byte[] key, String file, long pos) {
        Long fileId = fileIds.getOrDefault(bucket, Collections.emptyMap()).get(file);
        if (fileId == null) {
            throw new IllegalStateException("No file id for data file " + file);
        }
        entries.get(bucket).put(key, new FilePos(fileId, pos));
        return this;
    }

    /** Deletes the live row of {@code key}. */
    public TestingPositionIndexChangeBuilder delete(TableBucket bucket, byte[] key) {
        entries.get(bucket).put(key, null);
        return this;
    }

    /**
     * Writes every bucket's part and completes the change under {@code changeId}, on top of {@code
     * baseSnapshotId}, and returns the registration of the snapshot it leads to; the registered
     * index uses the file ids up to the largest added.
     */
    public LakeIndexRegistration commit(long changeId, long baseSnapshotId) throws IOException {
        long maxFileId = LakeIndexRegistration.NO_FILE_ID;
        for (Map<String, Long> files : fileIds.values()) {
            for (long id : files.values()) {
                maxFileId = Math.max(maxFileId, id);
            }
        }
        Map<TableBucket, PositionIndexStore.BucketChange> change = new HashMap<>();
        for (Map.Entry<TableBucket, TreeMap<byte[], FilePos>> b : entries.entrySet()) {
            PositionIndexStore.BucketPart part =
                    b.getValue().isEmpty()
                            ? PositionIndexStore.BucketPart.NONE
                            : store.writeBucket(
                                    changeId, b.getKey(), b.getValue().entrySet().iterator());
            Map<Long, String> files = new HashMap<>();
            for (Map.Entry<String, Long> f : fileIds.get(b.getKey()).entrySet()) {
                files.put(f.getValue(), f.getKey());
            }
            change.put(
                    b.getKey(),
                    new PositionIndexStore.BucketChange(part, files, Collections.emptyList()));
        }
        return store.commitChange(changeId, baseSnapshotId, maxFileId, change);
    }

    /**
     * Like {@link #commit(long, long)}, and returns the chain entry of the registration of {@code
     * snapshotId} with the change.
     */
    public PositionIndexStore.ChainEntry commit(long changeId, long baseSnapshotId, long snapshotId)
            throws IOException {
        LakeIndexRegistration registration = commit(changeId, baseSnapshotId);
        return new PositionIndexStore.ChainEntry(
                baseSnapshotId, snapshotId, registration.manifest());
    }

    /** Compares keys as unsigned bytes, which is the key order of the index. */
    public static int compareUnsigned(byte[] a, byte[] b) {
        return UnsignedBytes.lexicographicalComparator().compare(a, b);
    }
}
