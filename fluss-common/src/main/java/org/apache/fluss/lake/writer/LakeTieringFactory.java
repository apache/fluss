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

package org.apache.fluss.lake.writer;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeBaseChangedException;
import org.apache.fluss.lake.committer.LakeCommitRejectedException;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.committer.PartitionMarkDoneCommitter;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.SupportsFileChangePlanning;
import org.apache.fluss.lake.source.SupportsRowPositions;

import java.io.IOException;
import java.io.Serializable;

/**
 * The LakeTieringFactory interface defines how to create lake writers and committers. It provides
 * methods to create writers and committers for Fluss's rows to Paimon/Iceberg rows, and to obtain
 * serializers for write results and committable objects.
 *
 * @param <WriteResult> the type of the write result
 * @param <CommittableT> the type of the committable object
 * @since 0.7
 */
@PublicEvolving
public interface LakeTieringFactory<WriteResult, CommittableT> extends Serializable {

    String FLUSS_LAKE_TIERING_COMMIT_USER = "__fluss_lake_tiering";

    /**
     * Creates a lake writer to write Fluss's rows to Paimon/Iceberg rows.
     *
     * @param writerInitContext the context for initializing the writer
     * @return the lake writer
     * @throws IOException if an I/O error occurs
     */
    LakeWriter<WriteResult> createLakeWriter(WriterInitContext writerInitContext)
            throws IOException;

    /**
     * Returns the serializer for write results.
     *
     * @return the serializer for write results
     */
    SimpleVersionedSerializer<WriteResult> getWriteResultSerializer();

    /**
     * Creates a lake committer to commit to Paimon/Iceberg.
     *
     * @return the lake committer
     * @throws IOException if an I/O error occurs
     */
    LakeCommitter<WriteResult, CommittableT> createLakeCommitter(
            CommitterInitContext committerInitContext) throws IOException;

    /**
     * Returns whether this factory creates {@link PartitionMarkDoneCommitter} instances.
     *
     * <p>This check must not access lake resources. The committer checks whether the actual table
     * enables mark-done.
     */
    default boolean supportsPartitionMarkDone() {
        return false;
    }

    /**
     * Returns whether this factory tiers tables with deletion vectors. It must not access lake
     * resources.
     *
     * <p>A factory that does provide, for such tables:
     *
     * <ul>
     *   <li>lake writers that write delete files ({@link LakeWriter#writePositionDeletes});
     *   <li>a lake source that implements {@link SupportsFileChangePlanning}, whose record readers
     *       implement {@link SupportsRowPositions} and whose splits name their data files ({@link
     *       LakeSplit#fileNames()});
     *   <li>a lake committer that commits the data and delete files of a commit in one lake commit,
     *       only on its base snapshot ({@link LakeCommitter.CommitContext#baseSnapshotId()}) or a
     *       later one that rewrote no data file, and keeps the snapshot Fluss registered last from
     *       expiring. It throws {@link LakeCommitRejectedException} if the lake surely rejected a
     *       commit and {@link LakeBaseChangedException} if the table changed after the base; any
     *       other exception leaves the outcome unknown. Its abort deletes only files the
     *       committable wrote, never one a lake snapshot references.
     * </ul>
     *
     * @return whether this factory tiers tables with deletion vectors
     * @since 1.1
     */
    default boolean supportsDeletionVectors() {
        return false;
    }

    /**
     * Returns the serializer for committable objects.
     *
     * @return the serializer for committable objects
     */
    SimpleVersionedSerializer<CommittableT> getCommittableSerializer();
}
