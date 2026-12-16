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

import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.ChainEntry;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.UnsignedBytes;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Builds position index deltas in tests: it stages every bucket's part and writes them as a delta
 * to a {@link PositionIndexStore}. The buckets are added to the delta in the order they are added
 * here, so their data files are numbered in that order.
 */
public final class TestingPositionIndexDeltaBuilder {

    private final PositionIndexStore store;
    // bucket -> key -> position of its live row, null if it has none
    private final Map<TableBucket, TreeMap<byte[], FilePos>> entries = new LinkedHashMap<>();
    // bucket -> data file -> the bucket's own id for it
    private final Map<TableBucket, Map<String, Long>> fileIds = new HashMap<>();
    // bucket -> data files the delta removes
    private final Map<TableBucket, List<String>> removedFiles = new HashMap<>();

    public TestingPositionIndexDeltaBuilder(PositionIndexStore store) {
        this.store = store;
    }

    /**
     * Adds a bucket to the delta, with {@code files} mapping every data file of its puts to the
     * bucket's own id for it. A bucket without puts, deletes or files changes nothing.
     */
    public TestingPositionIndexDeltaBuilder add(TableBucket bucket, Map<String, Long> files) {
        entries.computeIfAbsent(
                bucket, k -> new TreeMap<>(TestingPositionIndexDeltaBuilder::compareUnsigned));
        fileIds.computeIfAbsent(bucket, k -> new HashMap<>()).putAll(files);
        return this;
    }

    /** Sets the live row of {@code key} to position {@code pos} of data file {@code file}. */
    public TestingPositionIndexDeltaBuilder put(
            TableBucket bucket, byte[] key, String file, long pos) {
        Long fileId = fileIds.getOrDefault(bucket, Collections.emptyMap()).get(file);
        if (fileId == null) {
            throw new IllegalStateException("No file id for data file " + file);
        }
        entries.get(bucket).put(key, new FilePos(fileId, pos));
        return this;
    }

    /** Deletes the live row of {@code key}. */
    public TestingPositionIndexDeltaBuilder delete(TableBucket bucket, byte[] key) {
        entries.get(bucket).put(key, null);
        return this;
    }

    /** Removes data file {@code file} from the bucket. */
    public TestingPositionIndexDeltaBuilder removeFile(TableBucket bucket, String file) {
        removedFiles.computeIfAbsent(bucket, k -> new ArrayList<>()).add(file);
        return this;
    }

    /**
     * Writes the delta on {@code baseSnapshotId}, whose index uses file ids up to {@code
     * maxFileId}, and returns the registration of the snapshot it leads to.
     */
    public LakeIndexRegistration write(long baseSnapshotId, long maxFileId) throws IOException {
        try (IndexDeltaWriter delta = store.newDelta(new IndexBase(baseSnapshotId, maxFileId))) {
            for (TableBucket bucket : entries.keySet()) {
                delta.addStagedBucket(stage(bucket, baseSnapshotId));
            }
            return delta.finish();
        }
    }

    /**
     * Like {@link #write(long, long)}, and returns the chain entry of the registration of {@code
     * snapshotId} with the delta.
     */
    public ChainEntry write(long baseSnapshotId, long maxFileId, long snapshotId)
            throws IOException {
        LakeIndexRegistration registration = write(baseSnapshotId, maxFileId);
        return new ChainEntry(baseSnapshotId, snapshotId, registration.getManifest());
    }

    /** Compares keys as unsigned bytes, which is the key order of the index. */
    public static int compareUnsigned(byte[] a, byte[] b) {
        return UnsignedBytes.lexicographicalComparator().compare(a, b);
    }

    private StagedBucketDelta stage(TableBucket bucket, long baseSnapshotId) throws IOException {
        try (StagedBucketWriter writer = store.stageBucket(bucket, baseSnapshotId)) {
            for (Map.Entry<byte[], FilePos> e : entries.get(bucket).entrySet()) {
                if (e.getValue() == null) {
                    writer.delete(e.getKey());
                } else {
                    writer.put(e.getKey(), e.getValue());
                }
            }
            for (Map.Entry<String, Long> f : fileIds.get(bucket).entrySet()) {
                writer.addFile(f.getValue(), f.getKey());
            }
            for (String f : removedFiles.getOrDefault(bucket, Collections.emptyList())) {
                writer.removeFile(f);
            }
            return writer.finish();
        }
    }
}
