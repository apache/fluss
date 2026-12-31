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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.util.DataFileSet;
import org.apache.iceberg.util.DeleteFileSet;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** The committable that derived from {@link IcebergWriteResult} to commit to Iceberg. */
public class IcebergCommittable implements Serializable {

    private static final long serialVersionUID = 1L;

    private final DataFileSet dataFiles;
    private final DeleteFileSet deleteFiles;
    @Nullable private final DeleteFileSet rewrittenDeleteFiles;

    private final List<RewriteDataFileResult> rewriteDataFiles;

    // the partition specs of the table by spec id, to serialize the files of the committable.
    // Null if restored from version 1 of the serializer, which did not persist the specs.
    @Nullable private final Map<Integer, PartitionSpec> specs;

    private IcebergCommittable(
            DataFileSet dataFiles,
            DeleteFileSet deleteFiles,
            @Nullable DeleteFileSet rewrittenDeleteFiles,
            List<RewriteDataFileResult> rewriteDataFiles,
            Map<Integer, PartitionSpec> specs) {
        this.dataFiles = dataFiles;
        this.deleteFiles = deleteFiles;
        this.rewrittenDeleteFiles = rewrittenDeleteFiles;
        this.rewriteDataFiles = rewriteDataFiles;
        this.specs = specs;
    }

    public DataFileSet getDataFiles() {
        return dataFiles;
    }

    public DeleteFileSet getDeleteFiles() {
        return deleteFiles;
    }

    /** Delete files replaced by this round. Version 1 committables had no such field. */
    public DeleteFileSet getRewrittenDeleteFiles() {
        return rewrittenDeleteFiles == null ? DeleteFileSet.create() : rewrittenDeleteFiles;
    }

    public List<RewriteDataFileResult> rewriteDataFileResults() {
        return rewriteDataFiles;
    }

    @Nullable
    public Map<Integer, PartitionSpec> specs() {
        return specs;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builder for {@link IcebergCommittable}, collecting {@link DataFile} and {@link DeleteFile}
     * entries.
     */
    public static class Builder {
        private final DataFileSet dataFiles = DataFileSet.create();
        private final DeleteFileSet deleteFiles = DeleteFileSet.create();
        private final DeleteFileSet rewrittenDeleteFiles = DeleteFileSet.create();

        private final List<RewriteDataFileResult> rewriteDataFileResults = new ArrayList<>();

        private final Map<Integer, PartitionSpec> specs = new HashMap<>();

        public Builder addDataFile(DataFile dataFile) {
            this.dataFiles.add(dataFile);
            return this;
        }

        public Builder addDeleteFile(DeleteFile deleteFile) {
            this.deleteFiles.add(deleteFile);
            return this;
        }

        /** Marks an existing delete file for removal from the new snapshot. */
        public Builder addRewrittenDeleteFile(DeleteFile file) {
            rewrittenDeleteFiles.add(file);
            return this;
        }

        public Builder addRewriteDataFileResult(RewriteDataFileResult rewriteDataFileResult) {
            this.rewriteDataFileResults.add(rewriteDataFileResult);
            return this;
        }

        public Builder addSpecs(Map<Integer, PartitionSpec> specs) {
            this.specs.putAll(specs);
            return this;
        }

        public IcebergCommittable build() {
            return new IcebergCommittable(
                    dataFiles, deleteFiles, rewrittenDeleteFiles, rewriteDataFileResults, specs);
        }
    }

    @Override
    public String toString() {
        return "IcebergCommittable{"
                + "dataFiles="
                + dataFiles
                + ", deleteFiles="
                + deleteFiles
                + "rewriteDataFiles = "
                + rewriteDataFiles
                + '}';
    }
}
