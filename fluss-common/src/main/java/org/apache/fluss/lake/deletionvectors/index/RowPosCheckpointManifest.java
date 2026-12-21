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
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * The manifest of a bucket's position index checkpoint. A checkpoint writer writes it last, and the
 * checkpoint is complete once it is written in full. It names the SST of the writer's attempt and
 * its size (none for an empty index), and maps every file id the index uses to its data file.
 */
@Internal
public final class RowPosCheckpointManifest {

    /** The file name of a checkpoint manifest. */
    public static final String FILE_NAME = "rowpos-checkpoint.manifest";

    private final List<SstFileEntry> ssts;
    private final Map<Long, String> files;

    /**
     * Creates a checkpoint manifest.
     *
     * @param ssts the SSTs of the index, in the order they apply
     * @param files the data files the index uses, by their file ids
     */
    public RowPosCheckpointManifest(List<SstFileEntry> ssts, Map<Long, String> files) {
        this.ssts = Collections.unmodifiableList(new ArrayList<>(ssts));
        this.files = Collections.unmodifiableMap(new TreeMap<>(files));
    }

    public List<SstFileEntry> getSsts() {
        return ssts;
    }

    /** Returns the data files the index uses, by their file ids. */
    public Map<Long, String> getFiles() {
        return files;
    }

    byte[] toJsonBytes() {
        return JsonSerdeUtils.writeValueAsBytes(this, RowPosCheckpointManifestJsonSerde.INSTANCE);
    }

    /**
     * Reads a manifest.
     *
     * @throws IllegalArgumentException if this release cannot read its format version
     * @throws UncheckedIOException if it is not complete JSON, for example a truncated file
     */
    static RowPosCheckpointManifest fromJsonBytes(byte[] bytes) {
        return JsonSerdeUtils.readValue(bytes, RowPosCheckpointManifestJsonSerde.INSTANCE);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof RowPosCheckpointManifest)) {
            return false;
        }
        RowPosCheckpointManifest that = (RowPosCheckpointManifest) o;
        return ssts.equals(that.ssts) && files.equals(that.files);
    }

    @Override
    public int hashCode() {
        return Objects.hash(ssts, files);
    }

    @Override
    public String toString() {
        return "RowPosCheckpointManifest{ssts=" + ssts + ", files=" + files.size() + '}';
    }
}
