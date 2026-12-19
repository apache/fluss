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

package org.apache.fluss.lake.paimon.tiering;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.PartitionMarkDoneCommitter;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.ParallelLogTieringFactory;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableInfo;

import java.io.IOException;
import java.util.Map;

/** Tiering writers and committers for Paimon. */
public class PaimonLakeTieringFactory
        implements ParallelLogTieringFactory<PaimonWriteResult, PaimonCommittable> {

    private static final long serialVersionUID = 1L;

    private final PaimonCatalogProvider paimonCatalogProvider;

    public PaimonLakeTieringFactory(Configuration paimonConfig) {
        this.paimonCatalogProvider = new PaimonCatalogProvider(paimonConfig);
    }

    @Override
    public LakeWriter<PaimonWriteResult> createLakeWriter(WriterInitContext writerInitContext)
            throws IOException {
        return new PaimonLakeWriter(paimonCatalogProvider, writerInitContext, -1);
    }

    @Override
    public SimpleVersionedSerializer<PaimonWriteResult> getWriteResultSerializer() {
        return new PaimonWriteResultSerializer();
    }

    @Override
    public PartitionMarkDoneCommitter<PaimonWriteResult, PaimonCommittable> createLakeCommitter(
            CommitterInitContext committerInitContext) throws IOException {
        return new PaimonLakeCommitter(paimonCatalogProvider, committerInitContext);
    }

    @Override
    public LakeWriter<PaimonWriteResult> createRangeWriter(
            WriterInitContext context, long offsetDisplacement) throws IOException {
        return new PaimonLakeWriter(paimonCatalogProvider, context, offsetDisplacement);
    }

    @Override
    public boolean supportsParallelLogSplits(TableInfo table) {
        // Fixed buckets restore the previous maximum file sequence number on the next write.
        Map<String, String> options = table.getCustomProperties().toMap();
        return !table.getBucketKeys().isEmpty()
                && !table.getTableConfig().isDataLakeAutoCompaction()
                && !Boolean.parseBoolean(options.get("paimon.row-tracking.enabled"))
                && !Boolean.parseBoolean(options.get("paimon.data-evolution.enabled"));
    }

    @Override
    public boolean supportsPartitionMarkDone() {
        return true;
    }

    @Override
    public SimpleVersionedSerializer<PaimonCommittable> getCommittableSerializer() {
        return new PaimonCommittableSerializer();
    }
}
