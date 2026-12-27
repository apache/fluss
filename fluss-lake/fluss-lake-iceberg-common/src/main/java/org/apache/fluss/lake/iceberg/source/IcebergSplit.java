/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.source;

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.source.LakeSplit;

import org.apache.iceberg.FileScanTask;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/** Split for Iceberg table. */
public class IcebergSplit implements LakeSplit {

    private static final long serialVersionUID = 1L;

    private final List<FileScanTask> fileScanTasks;
    // Retained only for Java deserialization of version 1 splits.
    private final @Nullable FileScanTask fileScanTask;
    private final int bucket;
    private final List<String> partition;

    public IcebergSplit(List<FileScanTask> fileScanTasks, int bucket, List<String> partition) {
        this.fileScanTasks = fileScanTasks;
        this.fileScanTask = null;
        this.bucket = bucket;
        this.partition = partition;
    }

    @Override
    public int bucket() {
        return bucket;
    }

    @Override
    public List<String> partition() {
        return partition;
    }

    @Override
    public List<String> fileNames() {
        return fileScanTasks.stream().map(IcebergSplit::getFileName).collect(Collectors.toList());
    }

    public List<FileScanTask> fileScanTasks() {
        return fileScanTasks;
    }

    private Object readResolve() {
        if (fileScanTasks == null && fileScanTask != null) {
            return new IcebergSplit(Collections.singletonList(fileScanTask), bucket, partition);
        }
        return this;
    }

    /** Returns the name of the data file the task reads, its last path segment. */
    static String getFileName(FileScanTask fileScanTask) {
        return new FsPath(fileScanTask.file().location()).getName();
    }

    @Override
    public String toString() {
        return "IcebergSplit{"
                + "tasks="
                + fileScanTasks
                + ", bucket="
                + bucket
                + ", partition="
                + partition
                + '}';
    }
}
