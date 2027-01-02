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

package org.apache.fluss.lake.delta.tiering;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.delta.DeltaConfig;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.TieringTableValidator;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableInfo;

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;

import java.io.IOException;

/** Implementation of {@link LakeTieringFactory} for Delta Lake. */
public class DeltaLakeTieringFactory
        implements LakeTieringFactory<DeltaWriteResult, DeltaCommittable>, TieringTableValidator {

    private final Configuration config;

    public DeltaLakeTieringFactory(Configuration config) {
        this.config = config;
    }

    @Override
    public void validateTable(TableInfo tableInfo) throws IOException {
        Engine engine = DeltaConfig.createEngine(config);
        String tablePath = DeltaConfig.tablePath(config, tableInfo.getLakeTablePath());
        Snapshot snapshot = TableManager.loadSnapshot(tablePath).build(engine);
        // The transaction is never committed, building it fails if Kernel can't write to the table.
        snapshot.buildUpdateTableTransaction(DeltaConfig.ENGINE_INFO, Operation.WRITE)
                .build(engine);
        DeltaLakeCommitter.checkTableMatchesFluss(snapshot, tableInfo);
    }

    @Override
    public LakeWriter<DeltaWriteResult> createLakeWriter(WriterInitContext writerInitContext)
            throws IOException {
        return new DeltaLakeWriter(config, writerInitContext);
    }

    @Override
    public SimpleVersionedSerializer<DeltaWriteResult> getWriteResultSerializer() {
        return new DeltaWriteResultSerializer();
    }

    @Override
    public LakeCommitter<DeltaWriteResult, DeltaCommittable> createLakeCommitter(
            CommitterInitContext committerInitContext) throws IOException {
        return new DeltaLakeCommitter(config, committerInitContext);
    }

    @Override
    public SimpleVersionedSerializer<DeltaCommittable> getCommittableSerializer() {
        return new DeltaCommittableSerializer();
    }
}
