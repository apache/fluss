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

package org.apache.fluss.lake.dv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * The manifest of one partition of a position index change ({@code rowpos.manifest}). For each
 * bucket, it lists the SST files, the data files the change adds and the data files it removes. It
 * also records its own format version and the {@link FilePos} encoding version of its SST values.
 */
@Internal
public class RowPosSstIndex {

    /** The file name of a manifest. */
    public static final String MANIFEST_FILE = "rowpos.manifest";

    private final Map<Integer, List<SstFileEntry>> bucketFiles;
    private final Map<Integer, Map<Long, String>> addedFiles;
    private final Map<Integer, List<String>> removedFiles;

    /** Creates a manifest from per-bucket SSTs, added files and removed files. */
    public static RowPosSstIndex manifest(
            Map<Integer, List<SstFileEntry>> bucketFiles,
            Map<Integer, Map<Long, String>> addedFiles,
            Map<Integer, List<String>> removedFiles) {
        return new RowPosSstIndex(bucketFiles, addedFiles, removedFiles);
    }

    private RowPosSstIndex(
            Map<Integer, List<SstFileEntry>> bucketFiles,
            Map<Integer, Map<Long, String>> addedFiles,
            Map<Integer, List<String>> removedFiles) {
        this.bucketFiles = bucketFiles;
        this.addedFiles = addedFiles;
        this.removedFiles = removedFiles;
    }

    /** Returns the data files a bucket adds, by their file ids. */
    public Map<Long, String> getAddedFiles(int bucketId) {
        Map<Long, String> m = addedFiles.get(bucketId);
        return m == null ? Collections.<Long, String>emptyMap() : m;
    }

    /** Returns the data files removed from a bucket's index. */
    public List<String> getRemovedFiles(int bucketId) {
        List<String> l = removedFiles.get(bucketId);
        return l == null ? Collections.<String>emptyList() : l;
    }

    /** Returns the buckets the manifest lists: those with SSTs, added file ids or removed files. */
    public Set<Integer> getBucketIds() {
        Set<Integer> ids = new TreeSet<>(bucketFiles.keySet());
        ids.addAll(addedFiles.keySet());
        ids.addAll(removedFiles.keySet());
        return Collections.unmodifiableSet(ids);
    }

    /** Returns the SST files of the given bucket, or an empty list if it has none. */
    public List<SstFileEntry> getFiles(int bucketId) {
        List<SstFileEntry> files = bucketFiles.get(bucketId);
        return files == null ? Collections.<SstFileEntry>emptyList() : files;
    }

    /** Serializes this manifest to JSON. */
    public byte[] toJsonBytes() {
        return JsonSerdeUtils.writeValueAsBytes(this, RowPosSstIndexJsonSerde.INSTANCE);
    }

    /**
     * Deserializes a manifest.
     *
     * @throws IllegalStateException if its format version is newer than this release reads
     */
    public static RowPosSstIndex fromJsonBytes(byte[] bytes) {
        return JsonSerdeUtils.readValue(bytes, RowPosSstIndexJsonSerde.INSTANCE);
    }

    /** An SST file of the manifest. */
    public static class SstFileEntry {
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
