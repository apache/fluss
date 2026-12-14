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

import org.apache.fluss.bucketing.BucketingFunction;
import org.apache.fluss.client.metadata.MetadataUpdater;
import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link LookupClient}. */
class LookupClientTest {

    @ParameterizedTest(name = "prefix={0}, composite bucket={1}")
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testPhysicalQueryBytesPreserveLogicalBucketRouting(boolean prefix, boolean composite)
            throws Exception {
        TablePath path = TablePath.of("test_db", "routing");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.TINYINT().copy(false))
                        .column("b", DataTypes.TINYINT().copy(false))
                        .column("c", DataTypes.TINYINT().copy(false))
                        .primaryKey(prefix ? Arrays.asList("a", "b", "c") : Arrays.asList("a", "b"))
                        .build();
        List<String> buckets = composite ? Arrays.asList("a", "b") : Collections.singletonList("a");
        for (KvKeyLayout layout : KvKeyLayout.values()) {
            TableDescriptor descriptor =
                    TableDescriptor.builder()
                            .schema(schema)
                            .distributedBy(3, buckets)
                            .property(ConfigOptions.TABLE_KV_FORMAT, KvFormat.COMPACTED)
                            .property(ConfigOptions.TABLE_KV_FORMAT_VERSION, 2)
                            .property(ConfigOptions.TABLE_KV_KEY_LAYOUT, layout)
                            .build();
            TableInfo info = TableInfo.of(path, 1L, 1, descriptor, null, 0, 0);
            TestingMetadataUpdater metadataUpdater =
                    TestingMetadataUpdater.builder(Collections.singletonMap(path, info)).build();
            RecordingLookupClient client = new RecordingLookupClient(metadataUpdater);
            try {
                TableLookup lookup =
                        new TableLookup(
                                info, new TestingSchemaGetter(1, schema), metadataUpdater, client);
                Lookuper lookuper =
                        prefix
                                ? lookup.lookupBy(buckets).createLookuper()
                                : lookup.createLookuper();
                for (byte leading : new byte[] {0, 1}) {
                    boolean single = prefix && !composite;
                    byte[] logical = single ? new byte[] {leading} : new byte[] {leading, 21};
                    byte[] physical =
                            layout == KvKeyLayout.PLAIN
                                    ? logical
                                    : ByteBuffer.allocate(logical.length + 1)
                                            .put((byte) 0)
                                            .put(logical)
                                            .array();
                    byte[] bucketKey = composite ? logical : new byte[] {leading};
                    int bucket = BucketingFunction.of(null).bucketing(bucketKey, 3);
                    GenericRow query =
                            single ? GenericRow.of(leading) : GenericRow.of(leading, (byte) 21);
                    lookuper.lookup(query).get();
                    assertThat(client.lastBucket).isEqualTo(new TableBucket(1L, bucket));
                    assertThat(client.lastKey).containsExactly(physical);
                }
            } finally {
                client.close(Duration.ofSeconds(5));
            }
        }
    }

    private static final class RecordingLookupClient extends LookupClient {
        private TableBucket lastBucket;
        private byte[] lastKey;

        RecordingLookupClient(MetadataUpdater metadataUpdater) {
            super(new Configuration(), metadataUpdater);
        }

        @Override
        public CompletableFuture<byte[]> lookup(
                TablePath path,
                TableBucket bucket,
                byte[] key,
                boolean insert,
                String partitionName,
                int count) {
            lastBucket = bucket;
            lastKey = key;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<List<byte[]>> prefixLookup(
                TablePath path, TableBucket bucket, byte[] key, int count) {
            lastBucket = bucket;
            lastKey = key;
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
    }

    @Test
    void testInvalidIndexLimit() {
        TestingMetadataUpdater updater = new TestingMetadataUpdater(Collections.emptyMap());
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_LOOKUP_SECONDARY_INDEX_MAX_CANDIDATES, 0);
        assertThatThrownBy(() -> new LookupClient(conf, updater))
                .isInstanceOf(IllegalArgumentException.class);
        LookupClient client = new LookupClient(new Configuration(), updater);
        try {
            IndexMetadata index = new IndexMetadata(2, 1, TablePath.of("db", "t"), "idx", 1);
            assertThatThrownBy(() -> client.indexPrefixLookup(index, 0, new byte[0], 0))
                    .isInstanceOf(IllegalArgumentException.class);
        } finally {
            client.close(Duration.ofSeconds(5));
        }
    }

    @Test
    void testContinuationShutdown() throws Exception {
        LookupClient client =
                new LookupClient(
                        new Configuration(), new TestingMetadataUpdater(Collections.emptyMap()));
        CompletableFuture<Void> blocker = new CompletableFuture<>();
        CountDownLatch running = new CountDownLatch(1);
        client.executeContinuation(
                () -> {
                    running.countDown();
                    return CompletableFuture.completedFuture(blocker.join());
                });
        CompletableFuture<Void> queued;
        try {
            assertThat(running.await(5, TimeUnit.SECONDS)).isTrue();
            queued = client.executeContinuation(() -> blocker);
            client.close(Duration.ZERO);
        } finally {
            blocker.complete(null);
        }
        CompletableFuture<Void> rejected = client.executeContinuation(() -> blocker);
        assertThatThrownBy(queued::join).hasCauseInstanceOf(IllegalStateException.class);
        assertThatThrownBy(rejected::join).hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void testInvalidRetryBackoffConfiguration() {
        TestingMetadataUpdater metadataUpdater =
                TestingMetadataUpdater.builder(Collections.emptyMap()).build();
        Duration[][] invalid = {
            {Duration.ofMillis(-1), Duration.ofSeconds(1)},
            {Duration.ofSeconds(2), Duration.ofSeconds(1)},
            {Duration.ZERO, Duration.ofMillis((long) Integer.MAX_VALUE + 1)},
            {Duration.ZERO, Duration.ofSeconds(Long.MAX_VALUE)}
        };
        for (Duration[] values : invalid) {
            Configuration conf = new Configuration();
            conf.set(ConfigOptions.CLIENT_LOOKUP_RETRY_BACKOFF, values[0]);
            conf.set(ConfigOptions.CLIENT_LOOKUP_RETRY_BACKOFF_MAX, values[1]);
            assertThatThrownBy(() -> new LookupClient(conf, metadataUpdater))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("client.lookup.retry-backoff");
        }
    }
}
