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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.metadata.DeletionVectors;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** An admin that serves deletion vectors the test completes, and records the requests for them. */
class TestingDeletionVectorsAdmin extends TestAdminAdapter {

    final List<Request> requests = new ArrayList<>();
    final List<PartitionInfo> partitions = new ArrayList<>();
    private final Map<TableBucket, CompletableFuture<DeletionVectors>> responses = new HashMap<>();

    /** Returns the response to every request for the bucket's deletion vectors. */
    CompletableFuture<DeletionVectors> response(TableBucket bucket) {
        return responses.computeIfAbsent(bucket, b -> new CompletableFuture<>());
    }

    @Override
    public CompletableFuture<DeletionVectors> getDeletionVectors(
            TablePath tablePath, TableBucket tableBucket, @Nullable Long snapshotId) {
        requests.add(new Request(tablePath, tableBucket, snapshotId));
        return response(tableBucket);
    }

    @Override
    public CompletableFuture<List<PartitionInfo>> listPartitionInfos(
            TablePath tablePath, boolean includeSystemPartitions) {
        return CompletableFuture.completedFuture(partitions);
    }

    /** A request for the deletion vectors of a bucket. */
    static class Request {
        final TablePath tablePath;
        final TableBucket bucket;
        @Nullable final Long snapshotId;

        private Request(TablePath tablePath, TableBucket bucket, @Nullable Long snapshotId) {
            this.tablePath = tablePath;
            this.bucket = bucket;
            this.snapshotId = snapshotId;
        }
    }
}
