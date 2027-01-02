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
 * checkpoint is complete once it is written in full. It lists the files of the bucket's RocksDB,
 * and maps every file id the index uses to its data file.
 */
@Internal
public final class RowPosCheckpointManifest {

    /** The file name of a checkpoint manifest. */
    public static final String FILE_NAME = "rowpos-checkpoint.manifest";

    private final List<CheckpointFileEntry> checkpointFiles;
    private final Map<Long, String> dataFileNamesById;

    /**
     * Creates a checkpoint manifest.
     *
     * @param checkpointFiles the files of the bucket's RocksDB
     * @param dataFileNamesById the data files the index uses, by their file ids
     */
    public RowPosCheckpointManifest(
            List<CheckpointFileEntry> checkpointFiles, Map<Long, String> dataFileNamesById) {
        this.checkpointFiles = Collections.unmodifiableList(new ArrayList<>(checkpointFiles));
        this.dataFileNamesById = Collections.unmodifiableMap(new TreeMap<>(dataFileNamesById));
    }

    public List<CheckpointFileEntry> getCheckpointFiles() {
        return checkpointFiles;
    }

    /** Returns the data files the index uses, by their file ids. */
    public Map<Long, String> getDataFileNamesById() {
        return dataFileNamesById;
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
        return checkpointFiles.equals(that.checkpointFiles)
                && dataFileNamesById.equals(that.dataFileNamesById);
    }

    @Override
    public int hashCode() {
        return Objects.hash(checkpointFiles, dataFileNamesById);
    }

    @Override
    public String toString() {
        return "RowPosCheckpointManifest{checkpointFiles="
                + checkpointFiles
                + ", dataFiles="
                + dataFileNamesById.size()
                + '}';
    }

    /** A file of the bucket's RocksDB, and the unique name it is stored under. */
    public static final class CheckpointFileEntry {
        private final String localName;
        private final String remoteName;
        private final long fileSize;

        public CheckpointFileEntry(String localName, String remoteName, long fileSize) {
            this.localName = localName;
            this.remoteName = remoteName;
            this.fileSize = fileSize;
        }

        public String getLocalName() {
            return localName;
        }

        public String getRemoteName() {
            return remoteName;
        }

        public long getFileSize() {
            return fileSize;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof CheckpointFileEntry)) {
                return false;
            }
            CheckpointFileEntry that = (CheckpointFileEntry) o;
            return fileSize == that.fileSize
                    && localName.equals(that.localName)
                    && remoteName.equals(that.remoteName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(localName, remoteName, fileSize);
        }

        @Override
        public String toString() {
            return localName + " (" + remoteName + ", " + fileSize + " bytes)";
        }
    }
}
