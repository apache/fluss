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
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexDeltaWriter;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.PositionIndexDeltaBase;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.RegisteredIndexDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.metadata.TableBucket;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

/**
 * A test model of a table's position index registrations, oldest first, as Fluss keeps them. The
 * first registration is for snapshot {@link #FIRST_SNAPSHOT}, and each later one is for the next
 * snapshot.
 */
public final class TestingRegisteredIndexDeltas {

    private static final long FIRST_SNAPSHOT = 100L;

    private final PositionIndexStore store;
    private final List<RegisteredIndexDelta> registeredDeltas = new ArrayList<>();
    private long nextSnapshot = FIRST_SNAPSHOT;
    private long maxFileId = LakeIndexRegistration.NO_FILE_ID;

    public TestingRegisteredIndexDeltas(PositionIndexStore store) {
        this.store = store;
    }

    RegisteredIndexDelta get(int index) {
        return registeredDeltas.get(index);
    }

    /** Returns the base of the next delta. */
    PositionIndexDeltaBase base() {
        return new PositionIndexDeltaBase(lastSnapshotId(), maxFileId);
    }

    public long lastSnapshotId() {
        return registeredDeltas.isEmpty()
                ? LakeIndexRegistration.EMPTY_LAKE
                : registeredDeltas.get(registeredDeltas.size() - 1).getSnapshotId();
    }

    /** Registers the next snapshot with the delta of {@code registration}. */
    public RegisteredIndexDelta append(LakeIndexRegistration registration) {
        RegisteredIndexDelta registeredDelta =
                new RegisteredIndexDelta(
                        registration.getBaseSnapshotId(),
                        nextSnapshot++,
                        registration.getManifest());
        registeredDeltas.add(registeredDelta);
        maxFileId = Math.max(maxFileId, registration.getMaxFileId());
        return registeredDelta;
    }

    /** Writes a delta with {@code parts} on the last snapshot, without registering it. */
    public LakeIndexRegistration writeDelta(StagedBucketDelta... parts) throws IOException {
        try (IndexDeltaWriter delta = store.newDelta(base())) {
            for (StagedBucketDelta part : parts) {
                delta.addStagedBucket(part);
            }
            return delta.finish();
        }
    }

    /** Writes an empty delta on the last snapshot, and registers the next snapshot with it. */
    RegisteredIndexDelta appendEmpty() throws IOException {
        return append(writeDelta());
    }

    /**
     * Stages a part of {@code bucket} with one key at position {@code pos} of data file {@code
     * file}.
     */
    static StagedBucketDelta stage(
            PositionIndexStore store,
            TableBucket bucket,
            long baseSnapshotId,
            String key,
            String file,
            long pos)
            throws IOException {
        try (StagedBucketWriter writer = store.stageBucket(bucket, baseSnapshotId)) {
            writer.put(key.getBytes(StandardCharsets.UTF_8), new FilePos(0, pos));
            writer.addFile(0, file);
            return writer.finish();
        }
    }

    static Path deltaDir(String manifest) {
        return localPath(manifest).getParent();
    }

    /** Returns the local path of a file of a store on a local file system. */
    static Path localPath(String path) {
        return Paths.get(new FsPath(path).toUri().getPath());
    }
}
