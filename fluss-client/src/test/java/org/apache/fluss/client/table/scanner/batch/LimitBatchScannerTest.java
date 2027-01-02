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

package org.apache.fluss.client.table.scanner.batch;

import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.rpc.TestingTabletGatewayService;
import org.apache.fluss.rpc.gateway.TabletServerGateway;
import org.apache.fluss.rpc.messages.LimitScanRequest;
import org.apache.fluss.rpc.messages.LimitScanResponse;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link LimitBatchScanner}. */
class LimitBatchScannerTest {

    @Test
    void testLogLimitScanReleasesArrowMemory() throws Exception {
        MemoryLogRecords records =
                genMemoryLogRecordsByObject(
                        Arrays.asList(new Object[] {1, "a"}, new Object[] {2, "b"}));
        byte[] recordBytes = new byte[records.sizeInBytes()];
        records.getMemorySegment().get(records.getPosition(), recordBytes);
        LimitScanResponse response =
                new LimitScanResponse().setIsLogTable(true).setRecords(recordBytes);

        LimitBatchScanner scanner =
                new LimitBatchScanner(
                        new Configuration(),
                        DATA1_TABLE_INFO,
                        new TableBucket(DATA1_TABLE_ID, 0),
                        new TestingSchemaGetter(DEFAULT_SCHEMA_ID, DATA1_SCHEMA),
                        new TestMetadataUpdater(new LimitScanGateway(response)),
                        null,
                        10);

        List<Integer> ids = new ArrayList<>();
        try (CloseableIterator<InternalRow> batch = scanner.pollBatch(Duration.ofSeconds(5))) {
            assertThat(batch).isNotNull();
            while (batch.hasNext()) {
                ids.add(batch.next().getInt(0));
            }
        }
        scanner.close();

        assertThat(ids).containsExactly(1, 2);
        // Every Arrow buffer must be released, otherwise the factory cannot free its chunks.
        assertThat(scanner.getArrowAllocatedBytes()).isZero();
    }

    private static final class LimitScanGateway extends TestingTabletGatewayService {
        private final LimitScanResponse response;

        private LimitScanGateway(LimitScanResponse response) {
            this.response = response;
        }

        @Override
        public CompletableFuture<LimitScanResponse> limitScan(LimitScanRequest request) {
            return CompletableFuture.completedFuture(response);
        }
    }

    private static final class TestMetadataUpdater extends MetadataUpdater {
        private final TabletServerGateway gateway;

        TestMetadataUpdater(TabletServerGateway gateway) {
            super(null, new Configuration(), Cluster.empty());
            this.gateway = gateway;
        }

        @Override
        public void checkAndUpdateMetadata(TablePath tablePath, TableBucket tableBucket) {}

        @Override
        public int leaderFor(TablePath tablePath, TableBucket tableBucket) {
            return 0;
        }

        @Override
        public TabletServerGateway newTabletServerClientForNode(int serverId) {
            return gateway;
        }
    }
}
