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

package org.apache.fluss.client.lookup;

import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.cluster.BucketLocation;
import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.exception.PartitionNotExistException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.rpc.messages.PbPrefixLookupRespForBucket;
import org.apache.fluss.rpc.messages.PbValueList;
import org.apache.fluss.rpc.messages.PrefixLookupRequest;
import org.apache.fluss.rpc.messages.PrefixLookupResponse;
import org.apache.fluss.rpc.protocol.ApiError;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.apache.fluss.client.metadata.TestingMetadataUpdater.COORDINATOR;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE1;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE2;
import static org.apache.fluss.client.metadata.TestingMetadataUpdater.NODE3;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PrefixKeyLookuper}. */
class PrefixKeyLookuperTest {

    private static final TablePath TABLE_PATH = TablePath.of("test_db", "legacy_paimon_table");
    private static final long TABLE_ID = 1L;
    private static final byte[] FIRST = "abcdefghij".getBytes(StandardCharsets.UTF_8);
    private static final byte[] SECOND = "klmnopqrst".getBytes(StandardCharsets.UTF_8);

    @Test
    void testClientFilterKeepsStringKeyWhenRowIsReused() throws Exception {
        assertClientFilterKeepsKeyWhenRowIsReused(DataTypes.STRING(), BinaryString::fromBytes);
    }

    @Test
    void testClientFilterKeepsBinaryKeyWhenRowIsReused() throws Exception {
        assertClientFilterKeepsKeyWhenRowIsReused(DataTypes.BYTES(), bytes -> bytes);
    }

    @Test
    void testLookupOfDroppedPartitionIsRetriedOnce() throws Exception {
        TableInfo tableInfo = partitionedTable();
        PhysicalTablePath path = PhysicalTablePath.of(TABLE_PATH, "p1");
        PhysicalTablePath otherPath = PhysicalTablePath.of(TABLE_PATH, "p2");
        ControllablePrefixLookupGateway gateway = new ControllablePrefixLookupGateway();
        TestingMetadataUpdater metadataUpdater =
                new TestingMetadataUpdater(
                        COORDINATOR,
                        Arrays.asList(NODE1, NODE2, NODE3),
                        Collections.singletonMap(TABLE_PATH, tableInfo),
                        Collections.singletonMap(NODE1.id(), gateway),
                        new Configuration()) {
                    @Override
                    public boolean checkAndUpdatePartitionMetadata(PhysicalTablePath partition) {
                        // a metadata refresh always fails with a retriable error
                        return getPartitionId(partition).isPresent();
                    }
                };
        metadataUpdater.updateCluster(partitionedCluster(path, 11L, otherPath, 20L));

        LookupClient lookupClient = new LookupClient(new Configuration(), metadataUpdater);
        try {
            PrefixKeyLookuper lookuper =
                    new PrefixKeyLookuper(
                            tableInfo,
                            new TestingSchemaGetter(tableInfo.getSchemaId(), tableInfo.getSchema()),
                            metadataUpdater,
                            lookupClient,
                            Arrays.asList("a", "p"));
            GenericRow key = GenericRow.of(1L, BinaryString.fromString("p1"));

            // other errors fail the lookup and keep the partition
            CompletableFuture<LookupResult> failed = lookuper.lookup(key);
            gateway.pollResponse()
                    .complete(errorResponse(11L, new InvalidRequestException("invalid")));
            assertThatThrownBy(() -> failed.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(InvalidRequestException.class);
            assertThat(gateway.pollPartitionId()).isEqualTo(11L);
            assertThat(metadataUpdater.getPartitionId(path)).hasValue(11L);

            // the partition is created again while a lookup with the old id is pending, and the
            // caller reuses the row
            CompletableFuture<LookupResult> retried = lookuper.lookup(key);
            CompletableFuture<PrefixLookupResponse> response = gateway.pollResponse();
            assertThat(gateway.pollPartitionId()).isEqualTo(11L);
            metadataUpdater.updateCluster(partitionedCluster(path, 12L, otherPath, 20L));
            key.setField(1, BinaryString.fromString("p2"));
            response.complete(errorResponse(11L, new PartitionNotExistException("dropped")));
            response = gateway.pollResponse();
            assertThat(gateway.pollPartitionId()).isEqualTo(12L);
            PrefixLookupResponse rows =
                    response(tableInfo, new Object[] {1L, 2L, BinaryString.fromString("p1")});
            rows.getBucketsRespAt(0).setPartitionId(12L);
            response.complete(rows);
            assertThat(retried.get(5, TimeUnit.SECONDS).getRowList()).hasSize(1);
            assertThat(metadataUpdater.getPartitionId(path)).hasValue(12L);

            // the partition is dropped again before the retry arrives
            key.setField(1, BinaryString.fromString("p1"));
            CompletableFuture<LookupResult> dropped = lookuper.lookup(key);
            response = gateway.pollResponse();
            metadataUpdater.updateCluster(partitionedCluster(path, 13L, otherPath, 20L));
            response.complete(errorResponse(12L, new PartitionNotExistException("dropped")));
            gateway.pollResponse()
                    .complete(errorResponse(13L, new PartitionNotExistException("dropped")));
            assertThat(dropped.get(5, TimeUnit.SECONDS).getRowList()).isEmpty();
            assertThat(gateway.pollPartitionId()).isEqualTo(12L);
            assertThat(gateway.pollPartitionId()).isEqualTo(13L);
            assertThat(gateway.partitionIds).isEmpty();
            assertThat(metadataUpdater.getPartitionId(path)).isEmpty();
            assertThat(metadataUpdater.getPartitionId(otherPath)).hasValue(20L);

            // without a refresh it is unknown whether the partition exists, so the lookup fails
            metadataUpdater.updateCluster(partitionedCluster(path, 14L, otherPath, 20L));
            CompletableFuture<LookupResult> unknown = lookuper.lookup(key);
            gateway.pollResponse()
                    .complete(errorResponse(14L, new PartitionNotExistException("dropped")));
            assertThatThrownBy(() -> unknown.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(PartitionNotExistException.class);
            assertThat(metadataUpdater.getPartitionId(path)).isEmpty();
        } finally {
            lookupClient.close(Duration.ofSeconds(5));
        }
    }

    /**
     * Legacy Paimon tables send the bucket key a to the server and filter b on the client. The
     * caller may reuse the lookup row's buffer while the response is pending, which must not change
     * the filter.
     */
    private static void assertClientFilterKeepsKeyWhenRowIsReused(
            DataType keyType, Function<byte[], Object> keyValue) throws Exception {
        TableInfo tableInfo = legacyPaimonTable(keyType);
        ControllablePrefixLookupGateway gateway = new ControllablePrefixLookupGateway();
        TestingMetadataUpdater metadataUpdater =
                TestingMetadataUpdater.builder(Collections.singletonMap(TABLE_PATH, tableInfo))
                        .withTabletServerGateway(NODE1.id(), gateway)
                        .build();
        metadataUpdater.updateCluster(cluster());

        LookupClient lookupClient = new LookupClient(new Configuration(), metadataUpdater);
        try {
            PrefixKeyLookuper lookuper =
                    new PrefixKeyLookuper(
                            tableInfo,
                            new TestingSchemaGetter(tableInfo.getSchemaId(), tableInfo.getSchema()),
                            metadataUpdater,
                            lookupClient,
                            Arrays.asList("a", "b"));
            byte[] buffer = FIRST.clone();
            CompletableFuture<LookupResult> result =
                    lookuper.lookup(GenericRow.of(1L, keyValue.apply(buffer)));

            // the request is sent and its response is held; the caller now reuses the buffer
            CompletableFuture<PrefixLookupResponse> response = gateway.pollResponse();
            assertThat(response).isNotNull();
            System.arraycopy(SECOND, 0, buffer, 0, buffer.length);
            response.complete(
                    response(
                            tableInfo,
                            new Object[] {1L, keyValue.apply(FIRST), 1L, "first"},
                            new Object[] {1L, keyValue.apply(SECOND), 1L, "second"}));

            List<InternalRow> rows = result.get(5, TimeUnit.SECONDS).getRowList();
            assertThat(rows)
                    .extracting(row -> row.getString(3).toString())
                    .containsExactly("first");
        } finally {
            lookupClient.close(Duration.ofSeconds(5));
        }
    }

    private static TableInfo legacyPaimonTable(DataType keyType) {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.BIGINT())
                        .column("b", keyType)
                        .column("c", DataTypes.BIGINT())
                        .column("v", DataTypes.STRING())
                        .primaryKey("a", "b", "c")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1, "a")
                        .property(ConfigOptions.TABLE_KV_FORMAT_VERSION, 1)
                        .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON)
                        .build();
        return TableInfo.of(TABLE_PATH, TABLE_ID, 1, descriptor, null, 0L, 0L);
    }

    private static Cluster cluster() {
        PhysicalTablePath path = PhysicalTablePath.of(TABLE_PATH);
        BucketLocation bucket =
                new BucketLocation(
                        path, new TableBucket(TABLE_ID, 0), NODE1.id(), new int[] {NODE1.id()});
        return new Cluster(
                Collections.singletonMap(NODE1.id(), NODE1),
                COORDINATOR,
                Collections.singletonMap(path, Collections.singletonList(bucket)),
                Collections.singletonMap(TABLE_PATH, TABLE_ID),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    private static TableInfo partitionedTable() {
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.BIGINT())
                        .column("b", DataTypes.BIGINT())
                        .column("p", DataTypes.STRING())
                        .primaryKey("a", "b", "p")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .partitionedBy("p")
                        .distributedBy(1, "a")
                        .build();
        return TableInfo.of(TABLE_PATH, TABLE_ID, 1, descriptor, null, 0L, 0L);
    }

    private static Cluster partitionedCluster(
            PhysicalTablePath path1, long id1, PhysicalTablePath path2, long id2) {
        Map<PhysicalTablePath, Long> partitionIds = new HashMap<>();
        partitionIds.put(path1, id1);
        partitionIds.put(path2, id2);
        Map<PhysicalTablePath, List<BucketLocation>> locations = new HashMap<>();
        partitionIds.forEach(
                (path, id) ->
                        locations.put(
                                path,
                                Collections.singletonList(
                                        new BucketLocation(
                                                path,
                                                new TableBucket(TABLE_ID, id, 0),
                                                NODE1.id(),
                                                new int[] {NODE1.id()}))));
        return new Cluster(
                Collections.singletonMap(NODE1.id(), NODE1),
                COORDINATOR,
                locations,
                Collections.singletonMap(TABLE_PATH, TABLE_ID),
                partitionIds,
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    private static PrefixLookupResponse errorResponse(long partitionId, Exception exception) {
        ApiError error = ApiError.fromThrowable(exception);
        PrefixLookupResponse response = new PrefixLookupResponse();
        response.addBucketsResp()
                .setPartitionId(partitionId)
                .setBucketId(0)
                .setError(error.error().code(), error.message());
        return response;
    }

    private static PrefixLookupResponse response(TableInfo tableInfo, Object[]... rows) {
        PbValueList values = new PbValueList();
        for (Object[] row : rows) {
            byte[] value =
                    ValueEncoder.encodeValue(
                            (short) tableInfo.getSchemaId(),
                            compactedRow(tableInfo.getRowType(), row));
            values.addValue(value, 0, value.length);
        }
        PbPrefixLookupRespForBucket bucket = new PbPrefixLookupRespForBucket();
        bucket.setBucketId(0);
        bucket.addAllValueLists(Collections.singletonList(values));
        PrefixLookupResponse response = new PrefixLookupResponse();
        response.addAllBucketsResps(Collections.singletonList(bucket));
        return response;
    }

    /** Holds every prefix lookup response until the test completes it. */
    private static final class ControllablePrefixLookupGateway extends TestTabletServerGateway {
        private final BlockingQueue<CompletableFuture<PrefixLookupResponse>> responses =
                new LinkedBlockingQueue<>();
        private final BlockingQueue<Long> partitionIds = new LinkedBlockingQueue<>();

        private ControllablePrefixLookupGateway() {
            super(false, Collections.emptySet());
        }

        @Override
        public CompletableFuture<PrefixLookupResponse> prefixLookup(PrefixLookupRequest request) {
            CompletableFuture<PrefixLookupResponse> response = new CompletableFuture<>();
            if (request.getBucketsReqAt(0).hasPartitionId()) {
                partitionIds.add(request.getBucketsReqAt(0).getPartitionId());
            }
            responses.add(response);
            return response;
        }

        private CompletableFuture<PrefixLookupResponse> pollResponse() throws InterruptedException {
            return responses.poll(5, TimeUnit.SECONDS);
        }

        private Long pollPartitionId() throws InterruptedException {
            return partitionIds.poll(5, TimeUnit.SECONDS);
        }
    }
}
