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

import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;
import org.apache.fluss.lake.iceberg.maintenance.RewriteDataFileResult;
import org.apache.fluss.lake.writer.StagedBucketProvider;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.io.WriteResult;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Map;

/** The write result of Iceberg lake writer to pass to committer to commit. */
public class IcebergWriteResult implements Serializable, StagedBucketProvider {

    private static final long serialVersionUID = 1L;

    // the normal result of tiering writing to iceberg
    private final WriteResult writeResult;

    // the partition specs of the table by spec id, to serialize the files of the write result.
    // Null if restored from version 1 of the serializer, which did not persist the specs.
    @Nullable private final Map<Integer, PartitionSpec> specs;

    // the rewrite result
    @Nullable private final RewriteDataFileResult rewriteDataFileResult;
    @Nullable private final StagedBucketDelta stagedBucket;

    public IcebergWriteResult(
            WriteResult writeResult,
            @Nullable Map<Integer, PartitionSpec> specs,
            @Nullable RewriteDataFileResult rewriteDataFileResult) {
        this(writeResult, specs, rewriteDataFileResult, null);
    }

    /** Creates a write result including the optional staged position index for this bucket. */
    public IcebergWriteResult(
            WriteResult writeResult,
            @Nullable Map<Integer, PartitionSpec> specs,
            @Nullable RewriteDataFileResult rewriteDataFileResult,
            @Nullable StagedBucketDelta stagedBucket) {
        this.writeResult = writeResult;
        this.specs = specs;
        this.rewriteDataFileResult = rewriteDataFileResult;
        this.stagedBucket = stagedBucket;
    }

    IcebergWriteResult withRewriteDataFileResult(@Nullable RewriteDataFileResult rewriteResult) {
        return new IcebergWriteResult(writeResult, specs, rewriteResult, stagedBucket);
    }

    @Override
    @Nullable
    public StagedBucketDelta stagedBucket() {
        return stagedBucket;
    }

    public WriteResult getWriteResult() {
        return writeResult;
    }

    @Nullable
    public Map<Integer, PartitionSpec> specs() {
        return specs;
    }

    @Nullable
    public RewriteDataFileResult rewriteDataFileResult() {
        return rewriteDataFileResult;
    }

    @Override
    public String toString() {
        return "IcebergWriteResult{"
                + "dataFiles="
                + writeResult.dataFiles().length
                + ", deleteFiles="
                + writeResult.deleteFiles().length
                + (rewriteDataFileResult != null
                        ? (", rewriteDataFiles=" + rewriteDataFileResult)
                        : "")
                + '}';
    }
}
