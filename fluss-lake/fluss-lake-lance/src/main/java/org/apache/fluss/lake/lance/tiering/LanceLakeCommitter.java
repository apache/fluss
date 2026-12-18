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

package org.apache.fluss.lake.lance.tiering;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.lance.LanceConfig;
import org.apache.fluss.lake.lance.utils.LanceDatasetAdapter;
import org.apache.fluss.metadata.TablePath;

import org.apache.arrow.memory.RootAllocator;
import org.lance.Dataset;
import org.lance.DatasetNotFoundException;
import org.lance.FragmentMetadata;
import org.lance.ReadOptions;
import org.lance.Transaction;
import org.lance.Version;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.writer.LakeTieringFactory.FLUSS_LAKE_TIERING_COMMIT_USER;

/** Implementation of {@link LakeCommitter} for Lance. */
public class LanceLakeCommitter implements LakeCommitter<LanceWriteResult, LanceCommittable> {
    private final LanceConfig config;
    private static final String committerName = "commit-user";
    private final RootAllocator allocator = new RootAllocator();

    public LanceLakeCommitter(Configuration options, TablePath tablePath) {
        this.config =
                LanceConfig.from(
                        options.toMap(),
                        Collections.emptyMap(),
                        tablePath.getDatabaseName(),
                        tablePath.getTableName());
    }

    @Override
    public LanceCommittable toCommittable(List<LanceWriteResult> lanceWriteResults)
            throws IOException {
        List<FragmentMetadata> fragments =
                lanceWriteResults.stream()
                        .map(LanceWriteResult::commitMessage)
                        .flatMap(List::stream)
                        .collect(Collectors.toList());
        return new LanceCommittable(fragments);
    }

    @Override
    public LakeCommitResult commit(LanceCommittable committable, CommitContext context)
            throws IOException {
        Map<String, String> properties = new HashMap<>(context.snapshotProperties());
        properties.put(committerName, FLUSS_LAKE_TIERING_COMMIT_USER);
        try {
            long snapshotId =
                    LanceDatasetAdapter.commitAppend(config, committable.committable(), properties);
            // Lance does not provide cumulative table stats API yet; leave stats as -1 (unknown).
            return LakeCommitResult.committedIsReadable(snapshotId);
        } catch (RuntimeException e) {
            // Wrap Lance JNI/runtime errors as IOException so that the caller (tiering
            // orchestrator) can uniformly retry / abort. The original cause is preserved so that
            // operators can distinguish e.g. concurrent-append conflicts from IO errors.
            throw new IOException(
                    "Failed to commit Lance snapshot for " + config.getDatasetUri(), e);
        }
    }

    @Override
    public void abort(LanceCommittable committable) throws IOException {
        // TODO lance does not have the API to proactively delete the written files yet, see
        // https://github.com/lancedb/lance/issues/4508
    }

    @Nullable
    @Override
    public CommittedLakeSnapshot getMissingLakeSnapshot(@Nullable Long latestLakeSnapshotIdOfFluss)
            throws IOException {
        ReadOptions options =
                new ReadOptions.Builder()
                        .setStorageOptions(LanceConfig.genStorageOptions(config))
                        .build();
        Dataset latest;
        try {
            latest =
                    Dataset.open()
                            .allocator(allocator)
                            .uri(config.getDatasetUri())
                            .readOptions(options)
                            .build();
        } catch (DatasetNotFoundException e) {
            return null;
        }

        try (Dataset dataset = latest) {
            List<Version> versions = dataset.listVersions();
            for (int i = versions.size() - 1; i >= 0; i--) {
                long version = versions.get(i).getId();
                if (latestLakeSnapshotIdOfFluss != null && version <= latestLakeSnapshotIdOfFluss) {
                    break;
                }
                try (Dataset snapshot = dataset.checkoutVersion(version);
                        Transaction transaction = snapshot.readTransaction().orElse(null)) {
                    if (transaction != null) {
                        Map<String, String> properties =
                                transaction.transactionProperties().orElse(Collections.emptyMap());
                        if (FLUSS_LAKE_TIERING_COMMIT_USER.equals(properties.get(committerName))) {
                            return new CommittedLakeSnapshot(version, properties);
                        }
                    }
                }
            }
        }
        return null;
    }

    @VisibleForTesting
    RootAllocator getAllocator() {
        return allocator;
    }

    @Override
    public void close() throws Exception {
        // Close the allocator regardless of any exception thrown by earlier stages: if any child
        // resource had leaked, allocator.close() would surface a "memory leaked" error which we
        // still want to propagate, but we must not skip the close itself.
        try {
            allocator.close();
        } catch (IllegalStateException leakError) {
            // Rethrow as a checked failure with an actionable message, keeping the original stack.
            throw new IOException(
                    "LanceLakeCommitter allocator reported leaked memory on close: "
                            + leakError.getMessage(),
                    leakError);
        }
    }
}
