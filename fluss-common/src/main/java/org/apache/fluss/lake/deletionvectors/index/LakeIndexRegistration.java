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

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * The position index delta registered with a lake snapshot, identified by the path of its delta
 * manifest. The registrations of a table, oldest first, are the history of its index.
 */
@Internal
public final class LakeIndexRegistration {

    /** The {@link #getMaxFileId()} of an index that never used a file id. */
    public static final long NO_FILE_ID = -1L;

    /** The base snapshot id of the first delta, which is made on an empty lake. */
    public static final long EMPTY_LAKE = -1L;

    private final String manifest;
    private final long baseSnapshotId;
    private final long maxFileId;

    /**
     * Creates a registration.
     *
     * @param manifest the path of the delta's manifest
     * @param baseSnapshotId the snapshot the delta applies to, or {@link #EMPTY_LAKE} for the first
     *     delta
     * @param maxFileId the largest data file id used by this delta or any earlier one, or {@link
     *     #NO_FILE_ID} if none. It never decreases, so new ids start above it
     */
    public LakeIndexRegistration(String manifest, long baseSnapshotId, long maxFileId) {
        this.manifest = checkNotNull(manifest, "manifest");
        this.baseSnapshotId = baseSnapshotId;
        this.maxFileId = maxFileId;
    }

    public String getManifest() {
        return manifest;
    }

    public long getBaseSnapshotId() {
        return baseSnapshotId;
    }

    public long getMaxFileId() {
        return maxFileId;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof LakeIndexRegistration)) {
            return false;
        }
        LakeIndexRegistration that = (LakeIndexRegistration) o;
        return baseSnapshotId == that.baseSnapshotId
                && maxFileId == that.maxFileId
                && manifest.equals(that.manifest);
    }

    @Override
    public int hashCode() {
        return Objects.hash(manifest, baseSnapshotId, maxFileId);
    }

    @Override
    public String toString() {
        return "LakeIndexRegistration{base="
                + baseSnapshotId
                + ", manifest="
                + manifest
                + ", maxFileId="
                + maxFileId
                + '}';
    }
}
