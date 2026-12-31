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
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * The manifest of one partition of a position index delta ({@code rowpos.manifest}). It lists what
 * the delta does to each bucket of the partition it touches. It also records its own format version
 * and the {@link FilePos} encoding version of its SST values.
 */
@Internal
public final class RowPosPartitionManifest {

    /** The file name of a partition manifest. */
    public static final String FILE_NAME = "rowpos.manifest";

    private final Map<Integer, BucketDelta> buckets;

    /** Creates a manifest from what the delta does to each bucket, by bucket id. */
    public RowPosPartitionManifest(Map<Integer, BucketDelta> buckets) {
        this.buckets = Collections.unmodifiableMap(new TreeMap<>(buckets));
    }

    /** Returns what the delta does to each bucket it touches, by bucket id. */
    public Map<Integer, BucketDelta> getBuckets() {
        return buckets;
    }

    byte[] toJsonBytes() {
        return JsonSerdeUtils.writeValueAsBytes(this, RowPosPartitionManifestJsonSerde.INSTANCE);
    }

    /**
     * Reads a manifest.
     *
     * @throws IllegalArgumentException if this release cannot read its format version
     */
    static RowPosPartitionManifest fromJsonBytes(byte[] bytes) {
        return JsonSerdeUtils.readValue(bytes, RowPosPartitionManifestJsonSerde.INSTANCE);
    }

    /** What a position index delta does to one bucket. */
    public static final class BucketDelta {
        private final List<SstFileEntry> ssts;
        private final Map<Long, String> addedFiles;
        private final List<String> removedFiles;

        /**
         * Creates what a delta does to one bucket.
         *
         * @param ssts the SSTs of keys and their new positions or tombstones, in the order they
         *     apply
         * @param addedFiles the data files the delta adds, by their file ids
         * @param removedFiles the data files the delta removes
         */
        public BucketDelta(
                List<SstFileEntry> ssts, Map<Long, String> addedFiles, List<String> removedFiles) {
            this.ssts = Collections.unmodifiableList(new ArrayList<>(ssts));
            this.addedFiles = Collections.unmodifiableMap(new TreeMap<>(addedFiles));
            this.removedFiles = Collections.unmodifiableList(new ArrayList<>(removedFiles));
        }

        public List<SstFileEntry> getSsts() {
            return ssts;
        }

        public Map<Long, String> getAddedFiles() {
            return addedFiles;
        }

        public List<String> getRemovedFiles() {
            return removedFiles;
        }

        /** Returns whether the delta changes nothing in the bucket. */
        public boolean isEmpty() {
            return ssts.isEmpty() && addedFiles.isEmpty() && removedFiles.isEmpty();
        }
    }

    /** An SST file of a position index. */
    public static final class SstFileEntry implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String fileName;
        private final long fileSize;

        public SstFileEntry(String fileName, long fileSize) {
            this.fileName = fileName;
            this.fileSize = fileSize;
        }

        public String getFileName() {
            return fileName;
        }

        public long getFileSize() {
            return fileSize;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            SstFileEntry that = (SstFileEntry) o;
            return fileSize == that.fileSize && Objects.equals(fileName, that.fileName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(fileName, fileSize);
        }

        @Override
        public String toString() {
            return "SstFileEntry{name='" + fileName + "', size=" + fileSize + '}';
        }
    }
}
