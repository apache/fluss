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

package org.apache.fluss.rpc.netty.client;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.AuthenticationException;
import org.apache.fluss.exception.DisconnectException;
import org.apache.fluss.exception.InvalidServerTypeException;
import org.apache.fluss.exception.RetriableAuthenticationException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.memory.UnmanagedPagedOutputView;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.Metric;
import org.apache.fluss.metrics.MetricType;
import org.apache.fluss.metrics.groups.AbstractMetricGroup;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.metrics.util.NOPMetricsGroup;
import org.apache.fluss.record.KvRecordBatchBuilder;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.rpc.TestingGatewayService;
import org.apache.fluss.rpc.TestingTabletGatewayService;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.ApiVersionsRequest;
import org.apache.fluss.rpc.messages.ApiVersionsResponse;
import org.apache.fluss.rpc.messages.CommitKvSnapshotRequest;
import org.apache.fluss.rpc.messages.CreateTableRequest;
import org.apache.fluss.rpc.messages.CreateTableResponse;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.FetchLogResponse;
import org.apache.fluss.rpc.messages.GetLatestKvSnapshotsRequest;
import org.apache.fluss.rpc.messages.GetTableSchemaRequest;
import org.apache.fluss.rpc.messages.ListDatabasesRequest;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.LookupResponse;
import org.apache.fluss.rpc.messages.PbApiVersion;
import org.apache.fluss.rpc.messages.PbFetchLogReqForTable;
import org.apache.fluss.rpc.messages.PbLookupReqForBucket;
import org.apache.fluss.rpc.messages.PbTableMetadata;
import org.apache.fluss.rpc.messages.PbTablePath;
import org.apache.fluss.rpc.messages.PrefixLookupRequest;
import org.apache.fluss.rpc.messages.PrefixLookupResponse;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.messages.PutKvResponse;
import org.apache.fluss.rpc.messages.UpdateMetadataRequest;
import org.apache.fluss.rpc.messages.UpdateMetadataResponse;
import org.apache.fluss.rpc.metrics.ClientMetricGroup;
import org.apache.fluss.rpc.metrics.TestingClientMetricGroup;
import org.apache.fluss.rpc.netty.client.ServerConnection.ConnectionState;
import org.apache.fluss.rpc.netty.server.NettyServer;
import org.apache.fluss.rpc.netty.server.RequestsMetrics;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.MessageCodec;
import org.apache.fluss.security.auth.AuthenticationFactory;
import org.apache.fluss.security.auth.ClientAuthenticator;
import org.apache.fluss.shaded.netty4.io.netty.bootstrap.Bootstrap;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBufAllocator;
import org.apache.fluss.shaded.netty4.io.netty.channel.Channel;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelFuture;
import org.apache.fluss.shaded.netty4.io.netty.channel.EventLoopGroup;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.DelegatingSslContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContextBuilder;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslHandshakeCompletionEvent;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.NetUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.channels.ClosedChannelException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.metrics.MetricNames.CLIENT_BYTES_IN_RATE_AVG;
import static org.apache.fluss.metrics.MetricNames.CLIENT_BYTES_IN_RATE_TOTAL;
import static org.apache.fluss.metrics.MetricNames.CLIENT_BYTES_OUT_RATE_AVG;
import static org.apache.fluss.metrics.MetricNames.CLIENT_BYTES_OUT_RATE_TOTAL;
import static org.apache.fluss.metrics.MetricNames.CLIENT_REQUESTS_IN_FLIGHT_TOTAL;
import static org.apache.fluss.metrics.MetricNames.CLIENT_REQUESTS_RATE_AVG;
import static org.apache.fluss.metrics.MetricNames.CLIENT_REQUESTS_RATE_TOTAL;
import static org.apache.fluss.metrics.MetricNames.CLIENT_REQUEST_LATENCY_MS_AVG;
import static org.apache.fluss.metrics.MetricNames.CLIENT_REQUEST_LATENCY_MS_MAX;
import static org.apache.fluss.metrics.MetricNames.CLIENT_RESPONSES_RATE_AVG;
import static org.apache.fluss.metrics.MetricNames.CLIENT_RESPONSES_RATE_TOTAL;
import static org.apache.fluss.rpc.netty.NettyUtils.getClientSocketChannelClass;
import static org.apache.fluss.rpc.netty.NettyUtils.newEventLoopGroup;
import static org.apache.fluss.rpc.protocol.UpdateMetadataRequestCompat.DELETED_TABLE_ID;
import static org.apache.fluss.testutils.ByteBufChannel.toByteArray;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.utils.NetUtils.getAvailablePort;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Test for {@link ServerConnection}. */
public class ServerConnectionTest {

    @Test
    void testReadModeRequiresNegotiatedSupport() throws Exception {
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignored) -> {});
        try {
            FetchLogRequest fetch = new FetchLogRequest().setReadMode(1);
            GetLatestKvSnapshotsRequest discovery =
                    new GetLatestKvSnapshotsRequest().setReadMode(1);
            assertThatThrownBy(
                            () ->
                                    connection.validateVersionCompatibility(
                                            ApiKeys.FETCH_LOG, (short) 1, fetch))
                    .isInstanceOf(UnsupportedVersionException.class);
            assertThatThrownBy(
                            () ->
                                    connection.validateVersionCompatibility(
                                            ApiKeys.GET_LATEST_KV_SNAPSHOTS, (short) 0, discovery))
                    .isInstanceOf(UnsupportedVersionException.class);
            connection.validateVersionCompatibility(ApiKeys.FETCH_LOG, (short) 2, fetch);
            connection.validateVersionCompatibility(
                    ApiKeys.GET_LATEST_KV_SNAPSHOTS, (short) 1, discovery);
        } finally {
            connection.close().get();
        }
    }

    @Test
    void testRecoveryAwareSnapshotSupportsLegacyProtocol() throws Exception {
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignored) -> {});
        try {
            CommitKvSnapshotRequest request = new CommitKvSnapshotRequest();
            connection.validateVersionCompatibility(ApiKeys.COMMIT_KV_SNAPSHOT, (short) 0, request);
            request.setPreviousRecoverySnapshotId(0L);
            connection.validateVersionCompatibility(ApiKeys.COMMIT_KV_SNAPSHOT, (short) 0, request);
            connection.validateVersionCompatibility(ApiKeys.COMMIT_KV_SNAPSHOT, (short) 1, request);
        } finally {
            connection.close().get();
        }
    }

    private EventLoopGroup eventLoopGroup;
    private Bootstrap bootstrap;
    private ClientAuthenticator clientAuthenticator;
    private Configuration conf;
    private NettyServer nettyServer;
    private ServerNode serverNode;
    private ServerNode serverNode2;
    private TestingGatewayService service;

    @BeforeEach
    void setUp() throws Exception {
        conf = new Configuration();
        buildNettyServer();

        eventLoopGroup = newEventLoopGroup(1, "fluss-netty-client-test");
        bootstrap =
                new Bootstrap()
                        .group(eventLoopGroup)
                        .channel(getClientSocketChannelClass(eventLoopGroup))
                        .handler(new ClientChannelInitializer(5000, false));
        clientAuthenticator =
                AuthenticationFactory.loadClientAuthenticatorSupplier(new Configuration()).get();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (nettyServer != null) {
            nettyServer.close();
        }

        if (eventLoopGroup != null) {
            eventLoopGroup.shutdownGracefully();
        }
    }

    @Test
    void testConnectionClose() {
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        ConnectionState connectionState = connection.getConnectionState();
        assertThat(connectionState).isEqualTo(ConnectionState.CONNECTING);

        GetTableSchemaRequest request =
                new GetTableSchemaRequest()
                        .setTablePath(
                                new PbTablePath().setDatabaseName("test").setTableName("test"))
                        .setSchemaId(0);
        connection.send(ApiKeys.GET_TABLE_SCHEMA, request);

        CompletableFuture<Void> future = connection.close();
        connectionState = connection.getConnectionState();
        assertThat(connectionState).isEqualTo(ConnectionState.DISCONNECTED);
        assertThat(future.isDone()).isTrue();

        assertThatThrownBy(() -> connection.send(ApiKeys.GET_TABLE_SCHEMA, request).get())
                .rootCause()
                .isInstanceOf(DisconnectException.class)
                .hasMessageContaining("Cannot send request to server");
        future = connection.close();
        assertThat(future.isDone()).isTrue();
    }

    @Test
    void testConnectionMetrics() throws ExecutionException, InterruptedException {
        MockMetricRegistry metricRegistry = new MockMetricRegistry();
        ClientMetricGroup client = new ClientMetricGroup(metricRegistry, "client");
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        client,
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        ServerConnection connection2 =
                new ServerConnection(
                        bootstrap,
                        serverNode2,
                        client,
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        LookupRequest request = new LookupRequest().setTableId(1);
        PbLookupReqForBucket pbLookupReqForBucket = request.addBucketsReq();
        pbLookupReqForBucket.setBucketId(1);
        assertThat(metricRegistry.registeredMetrics).hasSize(11);

        connection.send(ApiKeys.LOOKUP, request).get();
        connection2.send(ApiKeys.LOOKUP, request).get();

        assertThat(metricRegistry.registeredMetrics).hasSize(11);
        assertThat(metricRegistry.registeredMetrics.keySet())
                .containsExactlyInAnyOrder(
                        CLIENT_REQUESTS_RATE_AVG,
                        CLIENT_REQUESTS_RATE_TOTAL,
                        CLIENT_RESPONSES_RATE_AVG,
                        CLIENT_RESPONSES_RATE_TOTAL,
                        CLIENT_BYTES_IN_RATE_AVG,
                        CLIENT_BYTES_IN_RATE_TOTAL,
                        CLIENT_BYTES_OUT_RATE_AVG,
                        CLIENT_BYTES_OUT_RATE_TOTAL,
                        CLIENT_REQUEST_LATENCY_MS_AVG,
                        CLIENT_REQUEST_LATENCY_MS_MAX,
                        CLIENT_REQUESTS_IN_FLIGHT_TOTAL);
        Metric metric = metricRegistry.registeredMetrics.get(CLIENT_REQUESTS_RATE_AVG);
        assertThat(metric.getMetricType()).isEqualTo(MetricType.GAUGE);
        assertThat(((Gauge<?>) metric).getValue()).isEqualTo(1.0);
        metric = metricRegistry.registeredMetrics.get(CLIENT_REQUESTS_RATE_TOTAL);
        assertThat(metric.getMetricType()).isEqualTo(MetricType.GAUGE);
        assertThat(((Gauge<?>) metric).getValue()).isEqualTo(2L);
        connection.close().get();
    }

    @Test
    void testEncodingErrorDoesNotInterruptPendingRequests() throws Exception {
        CountDownLatch connectionLatch = new CountDownLatch(1);
        Bootstrap delayedBootstrap =
                new Bootstrap() {
                    @Override
                    public ChannelFuture connect(String host, int port) {
                        return bootstrap
                                .connect(host, port)
                                .addListener(f -> connectionLatch.await(1, TimeUnit.MINUTES));
                    }
                };
        ServerConnection connection =
                new ServerConnection(
                        delayedBootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            OutOfMemoryError error = new OutOfMemoryError("Direct buffer memory");
            ApiMessage request = mock(ApiMessage.class);
            when(request.totalSize()).thenReturn(0).thenThrow(error);
            when(request.writeTo(any(ByteBuf.class))).thenReturn(0);

            CompletableFuture<ApiMessage> failedFuture = connection.send(ApiKeys.LOOKUP, request);
            LookupRequest validRequest = new LookupRequest().setTableId(1);
            validRequest.addBucketsReq().setBucketId(1);
            CompletableFuture<ApiMessage> successfulFuture =
                    connection.send(ApiKeys.LOOKUP, validRequest);
            assertThat(failedFuture).isNotDone();
            assertThat(successfulFuture).isNotDone();

            connectionLatch.countDown();

            assertThatThrownBy(() -> failedFuture.get(20, TimeUnit.SECONDS)).hasCause(error);
            assertThat(successfulFuture.get(20, TimeUnit.SECONDS)).isNotNull();
            assertThat(connection.numInflightRequests()).isZero();
        } finally {
            connectionLatch.countDown();
            connection.close().get();
        }
    }

    @Test
    void testWrongServerType() {
        ServerNode wrongServerTypeNode =
                new ServerNode(
                        serverNode.id(),
                        serverNode.host(),
                        serverNode.port(),
                        ServerType.COORDINATOR);
        CountDownLatch countDownLatch = new CountDownLatch(1);
        Bootstrap mockBootstrap =
                new Bootstrap() {
                    @Override
                    public ChannelFuture connect(String host, int port) {
                        return bootstrap
                                .connect(host, port)
                                .addListener(f -> countDownLatch.await(1, TimeUnit.MINUTES));
                    }
                };
        ServerConnection connection =
                new ServerConnection(
                        mockBootstrap,
                        wrongServerTypeNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});

        // Pending request will be rejected with InvalidServerTypeException which is
        // InvalidRequestException.
        CompletableFuture<ApiMessage> future =
                connection.send(ApiKeys.LIST_DATABASES, new ListDatabasesRequest());
        assertThat(future).isNotDone();
        countDownLatch.countDown();
        assertThatThrownBy(future::get)
                .rootCause()
                .isInstanceOf(InvalidServerTypeException.class)
                .hasMessageContaining("Server type mismatch");

        // Later request will be rejected with DisconnectException which is also
        // InvalidRequestException.
        assertThatThrownBy(
                        () ->
                                connection
                                        .send(ApiKeys.LIST_DATABASES, new ListDatabasesRequest())
                                        .get())
                .rootCause()
                .isInstanceOf(DisconnectException.class);
    }

    @Test
    void testSendAfterAuthenticationFailureFailsWithSameCause() throws Exception {
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        retry(Duration.ofSeconds(20), () -> assertThat(connection.isReady()).isTrue());

        Channel channel = connection.channel();
        channel.eventLoop()
                .submit(
                        () ->
                                channel.pipeline()
                                        .fireUserEventTriggered(
                                                new SslHandshakeCompletionEvent(
                                                        new SSLException("untrusted"))))
                .get();

        assertThat(connection.getConnectionState()).isEqualTo(ConnectionState.DISCONNECTED);
        assertThatThrownBy(
                        () ->
                                connection
                                        .send(ApiKeys.LIST_DATABASES, new ListDatabasesRequest())
                                        .get())
                .cause()
                .isInstanceOf(AuthenticationException.class)
                .hasMessageContaining("untrusted");
    }

    @Test
    void testOnlyNonRetriableAuthenticationFailuresAreKept() {
        assertThat(
                        ServerConnection.isAuthenticationFailure(
                                new AuthenticationException(
                                        "TLS handshake failed", new SSLException("untrusted"))))
                .isTrue();
        assertThat(
                        ServerConnection.isAuthenticationFailure(
                                new AuthenticationException("Invalid password")))
                .isTrue();
        assertThat(
                        ServerConnection.isAuthenticationFailure(
                                new RetriableAuthenticationException("try again")))
                .isFalse();
        assertThat(ServerConnection.isAuthenticationFailure(new ClosedChannelException()))
                .isFalse();
    }

    @Test
    void testSslHandlerCreationFailureClosesConnection() throws Exception {
        SslContext failingSslContext =
                new DelegatingSslContext(SslContextBuilder.forClient().build()) {
                    @Override
                    protected void initEngine(SSLEngine engine) {
                        throw new IllegalStateException("cannot create engine");
                    }
                };
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        () -> failingSslContext,
                        null,
                        null,
                        (con, ignore) -> {});

        // Without the guard the connection is stuck in CONNECTING and never reaches DISCONNECTED.
        retry(
                Duration.ofSeconds(20),
                () ->
                        assertThat(connection.getConnectionState())
                                .isEqualTo(ConnectionState.DISCONNECTED));
        // The close future carries the failure cause.
        assertThatThrownBy(() -> connection.close().get(20, TimeUnit.SECONDS))
                .cause()
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cannot create engine");
    }

    @Test
    void testCreateTableWithSequenceGroupsRequiresVersionTwo() throws Exception {
        nettyServer.close();
        buildNettyServer(
                new TestingGatewayService() {
                    @Override
                    public CompletableFuture<ApiVersionsResponse> apiVersions(
                            ApiVersionsRequest request) {
                        return super.apiVersions(request)
                                .thenApply(
                                        response -> {
                                            for (PbApiVersion api : response.getApiVersionsList()) {
                                                if (api.getApiKey() == ApiKeys.CREATE_TABLE.id) {
                                                    api.setMaxVersion((short) 1);
                                                }
                                            }
                                            return response;
                                        });
                    }
                });
        ServerNode coordinator =
                new ServerNode(
                        serverNode.id(),
                        serverNode.host(),
                        serverNode.port(),
                        ServerType.COORDINATOR);
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        coordinator,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            Schema.Builder schema =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column("ts", DataTypes.INT())
                            .column("v", DataTypes.INT())
                            .primaryKey("id");
            CreateTableRequest request = new CreateTableRequest().setIgnoreIfExists(false);
            request.setTablePath().setDatabaseName("db").setTableName("orders");
            request.setTableJson(
                    TableDescriptor.builder().schema(schema.build()).build().toJsonBytes());
            assertThat(ApiKeys.CREATE_TABLE.lowestSupportedVersion).isZero();
            connection.validateVersionCompatibility(ApiKeys.CREATE_TABLE, (short) 0, request);
            request.setTableJson(
                    TableDescriptor.builder()
                            .schema(
                                    schema.sequenceGroup(
                                                    Schema.SequenceGroup.builder("g")
                                                            .sequenceBy("ts")
                                                            .columns("v")
                                                            .build())
                                            .build())
                            .build()
                            .toJsonBytes());
            for (short version : new short[] {0, ApiKeys.CREATE_TABLE_INDEXES_MIN_VERSION}) {
                assertThatThrownBy(
                                () ->
                                        connection.validateVersionCompatibility(
                                                ApiKeys.CREATE_TABLE, version, request))
                        .isInstanceOf(UnsupportedVersionException.class);
            }
            connection.validateVersionCompatibility(
                    ApiKeys.CREATE_TABLE,
                    ApiKeys.CREATE_TABLE_SEQUENCE_GROUPS_MIN_VERSION,
                    request);
            assertThatThrownBy(
                            () ->
                                    connection
                                            .send(ApiKeys.CREATE_TABLE, request)
                                            .get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(UnsupportedVersionException.class)
                    .cause()
                    .hasMessageContaining(
                            "Sequence groups require CREATE_TABLE version "
                                    + ApiKeys.CREATE_TABLE_SEQUENCE_GROUPS_MIN_VERSION);
        } finally {
            connection.close().get();
        }
    }

    @Test
    void testRejectBucketCountChangeForOldServer() throws Exception {
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            connection.validateVersionCompatibility(
                    ApiKeys.ALTER_TABLE, (short) 0, new AlterTableRequest());

            AlterTableRequest bucketCountRequest = new AlterTableRequest();
            bucketCountRequest.setModifyBucketCount().setNewBucketCount(8);
            assertThatThrownBy(
                            () ->
                                    connection.validateVersionCompatibility(
                                            ApiKeys.ALTER_TABLE, (short) 0, bucketCountRequest))
                    .isInstanceOf(UnsupportedVersionException.class)
                    .hasMessageContaining("requires ALTER_TABLE version 1 or newer")
                    .hasMessageContaining("negotiated version 0");
        } finally {
            connection.close().get();
        }
    }

    @Test
    void testRejectOrderedPointAccessForOldServer() throws Exception {
        AtomicInteger puts = new AtomicInteger();
        AtomicInteger lookups = new AtomicInteger();
        nettyServer.close();
        buildNettyServer(
                new TestingTabletGatewayService() {
                    @Override
                    public CompletableFuture<ApiVersionsResponse> apiVersions(
                            ApiVersionsRequest request) {
                        return super.apiVersions(request)
                                .thenApply(
                                        response -> {
                                            for (PbApiVersion version :
                                                    response.getApiVersionsList()) {
                                                if (version.getApiKey() == ApiKeys.PUT_KV.id) {
                                                    version.setMaxVersion(4);
                                                } else if (version.getApiKey()
                                                        == ApiKeys.LOOKUP.id) {
                                                    version.setMaxVersion(1);
                                                }
                                            }
                                            return response;
                                        });
                    }

                    @Override
                    public CompletableFuture<PutKvResponse> putKv(PutKvRequest request) {
                        puts.incrementAndGet();
                        return CompletableFuture.completedFuture(new PutKvResponse());
                    }

                    @Override
                    public CompletableFuture<LookupResponse> lookup(LookupRequest request) {
                        lookups.incrementAndGet();
                        return CompletableFuture.completedFuture(new LookupResponse());
                    }
                });
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            assertThat(connection.send(ApiKeys.PUT_KV, putKvRequest(null)).get())
                    .isInstanceOf(PutKvResponse.class);
            assertThat(connection.send(ApiKeys.LOOKUP, new LookupRequest().setTableId(1L)).get())
                    .isInstanceOf(LookupResponse.class);
            assertThatThrownBy(
                            () ->
                                    connection
                                            .send(
                                                    ApiKeys.PUT_KV,
                                                    putKvRequest(null).setOrderedKeys(true))
                                            .get())
                    .rootCause()
                    .isInstanceOf(UnsupportedVersionException.class);
            assertThatThrownBy(
                            () ->
                                    connection
                                            .send(
                                                    ApiKeys.LOOKUP,
                                                    new LookupRequest()
                                                            .setTableId(1L)
                                                            .setOrderedKeys(true))
                                            .get())
                    .rootCause()
                    .isInstanceOf(UnsupportedVersionException.class);
            assertThat(puts).hasValue(1);
            assertThat(lookups).hasValue(1);
        } finally {
            connection.close().get();
        }
    }

    @Test
    void testRejectRangeBoundsForOldServer() throws Exception {
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            org.apache.fluss.rpc.messages.ScanKvRequest request =
                    new org.apache.fluss.rpc.messages.ScanKvRequest();
            request.setBucketScanReq().setTableId(1).setBucketId(0);
            connection.validateVersionCompatibility(ApiKeys.SCAN_KV, (short) 0, request);
            for (boolean reverse : new boolean[] {false, true}) {
                org.apache.fluss.rpc.messages.ScanKvRequest directed =
                        new org.apache.fluss.rpc.messages.ScanKvRequest();
                directed.setBucketScanReq().setTableId(1).setBucketId(0).setReverse(reverse);
                assertThatThrownBy(
                                () ->
                                        connection.validateVersionCompatibility(
                                                ApiKeys.SCAN_KV, (short) 0, directed))
                        .isInstanceOf(UnsupportedVersionException.class);
                connection.validateVersionCompatibility(ApiKeys.SCAN_KV, (short) 1, directed);
            }

            request.getBucketScanReq().setStartKey(new byte[] {1});
            assertThatThrownBy(
                            () ->
                                    connection.validateVersionCompatibility(
                                            ApiKeys.SCAN_KV, (short) 0, request))
                    .isInstanceOf(UnsupportedVersionException.class)
                    .hasMessageContaining("SCAN_KV version 1");
            connection.validateVersionCompatibility(ApiKeys.SCAN_KV, (short) 1, request);
            org.apache.fluss.rpc.messages.ScanKvRequest upperOnly =
                    new org.apache.fluss.rpc.messages.ScanKvRequest();
            upperOnly.setBucketScanReq().setTableId(1).setBucketId(0).setEndKey(new byte[] {2});
            assertThatThrownBy(
                            () ->
                                    connection.validateVersionCompatibility(
                                            ApiKeys.SCAN_KV, (short) 0, upperOnly))
                    .isInstanceOf(UnsupportedVersionException.class);
        } finally {
            connection.close().get();
        }
    }

    @Test
    void testRejectBoundedPrefixLookupForOldServer() throws Exception {
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            org.apache.fluss.rpc.messages.PrefixLookupRequest request =
                    new org.apache.fluss.rpc.messages.PrefixLookupRequest().setTableId(1);
            org.apache.fluss.rpc.messages.PbPrefixLookupReqForBucket bucket =
                    request.addBucketsReq().setBucketId(0);
            bucket.addKey(new byte[] {1});
            connection.validateVersionCompatibility(ApiKeys.PREFIX_LOOKUP, (short) 1, request);
            for (boolean reverse : new boolean[] {false, true}) {
                org.apache.fluss.rpc.messages.PrefixLookupRequest directed =
                        new org.apache.fluss.rpc.messages.PrefixLookupRequest().setTableId(1);
                directed.addBucketsReq()
                        .setBucketId(0)
                        .addLookup()
                        .setPrefixKey(new byte[] {1})
                        .setReverse(reverse);
                assertThatThrownBy(
                                () ->
                                        connection.validateVersionCompatibility(
                                                ApiKeys.PREFIX_LOOKUP, (short) 2, directed))
                        .isInstanceOf(UnsupportedVersionException.class);
                connection.validateVersionCompatibility(ApiKeys.PREFIX_LOOKUP, (short) 3, directed);
            }

            bucket.clearKeys();
            bucket.addLookup().setPrefixKey(new byte[] {1}).setStartKey(new byte[] {1, 2});
            assertThatThrownBy(
                            () ->
                                    connection.validateVersionCompatibility(
                                            ApiKeys.PREFIX_LOOKUP, (short) 1, request))
                    .isInstanceOf(UnsupportedVersionException.class)
                    .hasMessageContaining("PREFIX_LOOKUP version 3");
            connection.validateVersionCompatibility(ApiKeys.PREFIX_LOOKUP, (short) 3, request);
        } finally {
            connection.close().get();
        }
    }

    private static CreateTableRequest createTableRequest(boolean indexed) {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id");
        if (indexed) {
            schema.index("idx", "v");
        }
        CreateTableRequest request =
                new CreateTableRequest()
                        .setIgnoreIfExists(false)
                        .setTableJson(
                                TableDescriptor.builder()
                                        .schema(schema.build())
                                        .build()
                                        .toJsonBytes());
        request.setTablePath().setDatabaseName("db").setTableName(indexed ? "indexed" : "ordinary");
        return request;
    }

    @ParameterizedTest
    @ValueSource(shorts = {0, 1})
    void testRejectUnsupportedRequestsForOldServer(short prefixLookupVersion) throws Exception {
        nettyServer.close();
        OldVersionGatewayService oldServer = new OldVersionGatewayService(prefixLookupVersion);
        buildNettyServer(oldServer);

        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            assertThat(connection.send(ApiKeys.PUT_KV, putKvRequest(null)).get())
                    .isInstanceOf(PutKvResponse.class);

            assertThatThrownBy(
                            () ->
                                    connection
                                            .send(ApiKeys.PUT_KV, putKvRequest("dt=20260823"))
                                            .get())
                    .rootCause()
                    .isInstanceOf(UnsupportedVersionException.class)
                    .hasMessageContaining("require PUT_KV version 3 or newer")
                    .hasMessageContaining("negotiated version 2");

            assertThat(connection.send(ApiKeys.PRODUCE_LOG, produceLogRequest(null)).get())
                    .isInstanceOf(ProduceLogResponse.class);

            assertThatThrownBy(
                            () ->
                                    connection
                                            .send(
                                                    ApiKeys.PRODUCE_LOG,
                                                    produceLogRequest("dt=20260823"))
                                            .get())
                    .rootCause()
                    .isInstanceOf(UnsupportedVersionException.class)
                    .hasMessageContaining("require PRODUCE_LOG version 1 or newer")
                    .hasMessageContaining("negotiated version 0");

            PrefixLookupRequest lookup = new PrefixLookupRequest().setTableId(1);
            assertThat(connection.send(ApiKeys.PREFIX_LOOKUP, lookup).get())
                    .isInstanceOf(PrefixLookupResponse.class);
            assertThatThrownBy(
                            () ->
                                    connection
                                            .send(ApiKeys.PREFIX_LOOKUP, lookup.setMaxCandidates(2))
                                            .get())
                    .hasCauseInstanceOf(UnsupportedVersionException.class);
            assertThat(oldServer.prefixLookups).hasValue(1);
        } finally {
            connection.close().get();
        }
    }

    @Test
    void testCreateTableVersionCompatibility() throws Exception {
        try (ServerSocket coordinator = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            coordinator.setSoTimeout(10000);
            ServerNode node =
                    new ServerNode(
                            0,
                            coordinator.getInetAddress().getHostAddress(),
                            coordinator.getLocalPort(),
                            ServerType.COORDINATOR);
            ServerConnection admin =
                    new ServerConnection(
                            bootstrap,
                            node,
                            TestingClientMetricGroup.newInstance(),
                            clientAuthenticator,
                            null,
                            null,
                            null,
                            (con, ignored) -> {});
            try {
                CreateTableRequest request = new CreateTableRequest();
                admin.validateVersionCompatibility(ApiKeys.CREATE_TABLE, (short) 0, request);
                request.setTableJson(new byte[0]);
                admin.validateVersionCompatibility(ApiKeys.CREATE_TABLE, (short) 0, request);
                request.setTableJson(new byte[] {'{'});
                admin.validateVersionCompatibility(ApiKeys.CREATE_TABLE, (short) 0, request);
                CreateTableRequest indexed = createTableRequest(true);
                admin.validateVersionCompatibility(ApiKeys.CREATE_TABLE, (short) 1, indexed);

                CreateTableRequest ordinary = createTableRequest(false);
                CompletableFuture<ApiMessage> result = admin.send(ApiKeys.CREATE_TABLE, ordinary);
                try (Socket socket = coordinator.accept()) {
                    socket.setSoTimeout(10000);
                    ApiVersionsResponse versions =
                            new ApiVersionsResponse()
                                    .setServerType(ServerType.COORDINATOR.toTypeId());
                    versions.addApiVersion()
                            .setApiKey(ApiKeys.CREATE_TABLE.id)
                            .setMinVersion(0)
                            .setMaxVersion(0);
                    respondV0(socket, ApiKeys.API_VERSIONS, versions);
                    assertThat(respondV0(socket, ApiKeys.CREATE_TABLE, new CreateTableResponse()))
                            .isEqualTo(ordinary.toByteArray());
                    assertThat(result.get(10, TimeUnit.SECONDS))
                            .isInstanceOf(CreateTableResponse.class);
                    assertThatThrownBy(
                                    () ->
                                            admin.send(ApiKeys.CREATE_TABLE, indexed)
                                                    .get(10, TimeUnit.SECONDS))
                            .rootCause()
                            .isInstanceOf(UnsupportedVersionException.class)
                            .hasMessageContaining("requires CREATE_TABLE version 1 or newer")
                            .hasMessageContaining("negotiated version 0");
                    admin.close().get();
                    assertThat(socket.getInputStream().read()).isEqualTo(-1);
                }
            } finally {
                admin.close().get();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(shorts = {0, 1})
    void testTableDeletionUsesNegotiatedVersion(short supportedVersion) throws Exception {
        CompletableFuture<PbTableMetadata> received = new CompletableFuture<>();
        nettyServer.close();
        buildNettyServer(
                new TestingTabletGatewayService() {
                    @Override
                    public CompletableFuture<ApiVersionsResponse> apiVersions(
                            ApiVersionsRequest request) {
                        return super.apiVersions(request)
                                .thenApply(
                                        response -> {
                                            for (PbApiVersion api : response.getApiVersionsList()) {
                                                if (api.getApiKey() == ApiKeys.UPDATE_METADATA.id) {
                                                    api.setMaxVersion(supportedVersion);
                                                }
                                            }
                                            return response;
                                        });
                    }

                    @Override
                    public CompletableFuture<UpdateMetadataResponse> updateMetadata(
                            UpdateMetadataRequest request) {
                        received.complete(
                                new PbTableMetadata().copyFrom(request.getTableMetadataAt(0)));
                        return CompletableFuture.completedFuture(new UpdateMetadataResponse());
                    }
                });
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            UpdateMetadataRequest request = new UpdateMetadataRequest();
            PbTableMetadata deletion =
                    request.addTableMetadata()
                            .setTableId(10L)
                            .setDeleted(true)
                            .setSchemaId(0)
                            .setTableJson(new byte[0])
                            .setCreatedTime(-1L)
                            .setModifiedTime(-1L);
            deletion.setTablePath().setDatabaseName("db").setTableName("orders");
            connection.send(ApiKeys.UPDATE_METADATA, request).get();
            PbTableMetadata table = received.get();
            assertThat(table.getTableId())
                    .isEqualTo(supportedVersion == 0 ? DELETED_TABLE_ID : 10L);
            assertThat(table.hasDeleted()).isEqualTo(supportedVersion == 1);
        } finally {
            connection.close().get();
        }
    }

    @ParameterizedTest
    @ValueSource(shorts = {0, 1})
    void testVariantProjectionUsesNegotiatedFetchVersion(short supportedVersion) throws Exception {
        CompletableFuture<FetchLogRequest> received = new CompletableFuture<>();
        nettyServer.close();
        buildNettyServer(
                new TestingTabletGatewayService() {
                    @Override
                    public CompletableFuture<ApiVersionsResponse> apiVersions(
                            ApiVersionsRequest request) {
                        return super.apiVersions(request)
                                .thenApply(
                                        response -> {
                                            for (PbApiVersion api : response.getApiVersionsList()) {
                                                if (api.getApiKey() == ApiKeys.FETCH_LOG.id) {
                                                    api.setMaxVersion(supportedVersion);
                                                }
                                            }
                                            return response;
                                        });
                    }

                    @Override
                    public CompletableFuture<FetchLogResponse> fetchLog(FetchLogRequest request) {
                        received.complete(new FetchLogRequest().copyFrom(request));
                        return CompletableFuture.completedFuture(new FetchLogResponse());
                    }
                });
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignored) -> {});
        try {
            FetchLogRequest request =
                    new FetchLogRequest().setFollowerServerId(-1).setMaxBytes(4096);
            PbFetchLogReqForTable table =
                    request.addTablesReq()
                            .setTableId(5)
                            .setProjectionPushdownEnabled(true)
                            .setProjectedFields(new int[] {0, 2});
            table.addVariantFieldProjection().setColumnIndex(2).addFieldName("name");
            table.addBucketsReq().setBucketId(0).setFetchOffset(12).setMaxFetchBytes(4096);
            connection.send(ApiKeys.FETCH_LOG, request).get();
            PbFetchLogReqForTable actual = received.get().getTablesReqAt(0);
            assertThat(actual.getVariantFieldProjectionsCount()).isEqualTo(supportedVersion);
            assertThat(actual.isProjectionPushdownEnabled()).isTrue();
            assertThat(actual.getProjectedFields()).containsExactly(0, 2);
            assertThat(actual.getBucketsReqAt(0).getFetchOffset()).isEqualTo(12);
            assertThat(table.getVariantFieldProjectionsCount()).isEqualTo(1);
            assertThat(table.getVariantFieldProjectionAt(0).getFieldNamesList())
                    .containsExactly("name");
        } finally {
            connection.close().get();
        }
    }

    @ParameterizedTest
    @ValueSource(shorts = {3, 4})
    void testKvRecordFormatVersionNegotiation(short version) throws Exception {
        nettyServer.close();
        VersionedWriteGatewayService gateway = new VersionedWriteGatewayService(version);
        buildNettyServer(gateway);
        ServerConnection connection =
                new ServerConnection(
                        bootstrap,
                        serverNode,
                        TestingClientMetricGroup.newInstance(),
                        clientAuthenticator,
                        null,
                        null,
                        null,
                        (con, ignore) -> {});
        try {
            connection.send(ApiKeys.PUT_KV, recordFormatRequest(false)).get(10, TimeUnit.SECONDS);
            assertThat(gateway.writes.get()).isEqualTo(1);
            PutKvRequest mixed = recordFormatRequest(false);
            mixed.addBucketsReq().setBucketId(1).setRecordsBytesView(recordBytes(true));
            if (version < 4) {
                assertThatThrownBy(
                                () ->
                                        connection
                                                .send(ApiKeys.PUT_KV, mixed)
                                                .get(10, TimeUnit.SECONDS))
                        .rootCause()
                        .isInstanceOf(UnsupportedVersionException.class);
                assertThat(gateway.writes.get()).isEqualTo(1);
            } else {
                connection.send(ApiKeys.PUT_KV, mixed).get(10, TimeUnit.SECONDS);
                assertThat(gateway.writes.get()).isEqualTo(2);
            }
            connection.send(ApiKeys.PUT_KV, recordFormatRequest(false)).get(10, TimeUnit.SECONDS);
            assertThat(gateway.writes.get()).isEqualTo(version < 4 ? 2 : 3);
        } finally {
            connection.close().get();
        }
    }

    private static PutKvRequest recordFormatRequest(boolean hasMutationType) throws Exception {
        PutKvRequest request = new PutKvRequest().setTableId(1L).setAcks(1).setTimeoutMs(10_000);
        request.addBucketsReq().setBucketId(0).setRecordsBytesView(recordBytes(hasMutationType));
        return request;
    }

    private static BytesView recordBytes(boolean hasMutationType) throws Exception {
        try (KvRecordBatchBuilder builder =
                KvRecordBatchBuilder.builder(
                        1,
                        1024,
                        new UnmanagedPagedOutputView(256),
                        KvFormat.COMPACTED,
                        hasMutationType)) {
            return builder.build();
        }
    }

    private static class VersionedWriteGatewayService extends TestingTabletGatewayService {
        private final short version;
        private final AtomicInteger writes = new AtomicInteger();

        private VersionedWriteGatewayService(short version) {
            this.version = version;
        }

        @Override
        public CompletableFuture<ApiVersionsResponse> apiVersions(ApiVersionsRequest request) {
            return super.apiVersions(request)
                    .thenApply(
                            response -> {
                                for (PbApiVersion api : response.getApiVersionsList()) {
                                    if (api.getApiKey() == ApiKeys.PUT_KV.id) {
                                        api.setMaxVersion(version);
                                    }
                                }
                                return response;
                            });
        }

        @Override
        public CompletableFuture<PutKvResponse> putKv(PutKvRequest request) {
            writes.incrementAndGet();
            return CompletableFuture.completedFuture(new PutKvResponse());
        }
    }

    private static PutKvRequest putKvRequest(String originalPartitionName) {
        PutKvRequest request = new PutKvRequest().setTableId(1L).setAcks(1).setTimeoutMs(10_000);
        request.addBucketsReq().setBucketId(0).setRecords(new byte[0]);
        if (originalPartitionName != null) {
            request.getBucketsReqAt(0).setOriginalPartitionName(originalPartitionName);
        }
        return request;
    }

    private static ProduceLogRequest produceLogRequest(String originalPartitionName) {
        ProduceLogRequest request =
                new ProduceLogRequest().setTableId(1L).setAcks(1).setTimeoutMs(10_000);
        request.addBucketsReq().setBucketId(0).setRecords(new byte[0]);
        if (originalPartitionName != null) {
            request.getBucketsReqAt(0).setOriginalPartitionName(originalPartitionName);
        }
        return request;
    }

    private void buildNettyServer() throws Exception {
        buildNettyServer(new TestingTabletGatewayService());
    }

    private void buildNettyServer(TestingGatewayService gatewayService) throws Exception {
        try (NetUtils.Port availablePort = getAvailablePort();
                NetUtils.Port availablePort2 = getAvailablePort()) {
            serverNode =
                    new ServerNode(
                            1, "localhost", availablePort.getPort(), ServerType.TABLET_SERVER);
            serverNode2 =
                    new ServerNode(
                            2, "localhost", availablePort2.getPort(), ServerType.TABLET_SERVER);
            service = gatewayService;
            MetricGroup metricGroup = NOPMetricsGroup.newInstance();
            nettyServer =
                    new NettyServer(
                            conf,
                            Arrays.asList(
                                    new Endpoint(serverNode.host(), serverNode.port(), "INTERNAL"),
                                    new Endpoint(serverNode2.host(), serverNode2.port(), "CLIENT")),
                            service,
                            metricGroup,
                            RequestsMetrics.createCoordinatorServerRequestMetrics(metricGroup));
            nettyServer.start();
        }
    }

    private static byte[] respondV0(Socket socket, ApiKeys api, ApiMessage response)
            throws IOException {
        DataInputStream input = new DataInputStream(socket.getInputStream());
        byte[] payload = new byte[input.readInt() - MessageCodec.REQUEST_HEADER_LENGTH];
        assertThat(input.readShort()).isEqualTo(api.id);
        assertThat(input.readShort()).isZero();
        int requestId = input.readInt();
        input.readFully(payload);
        socket.getOutputStream()
                .write(
                        toByteArray(
                                MessageCodec.encodeSuccessResponse(
                                        ByteBufAllocator.DEFAULT, requestId, response)));
        return payload;
    }

    private static class OldVersionGatewayService extends TestingTabletGatewayService {
        private final short prefixLookupVersion;
        private final AtomicInteger prefixLookups = new AtomicInteger();

        private OldVersionGatewayService(short prefixLookupVersion) {
            this.prefixLookupVersion = prefixLookupVersion;
        }

        @Override
        public CompletableFuture<ApiVersionsResponse> apiVersions(ApiVersionsRequest request) {
            return super.apiVersions(request)
                    .thenApply(
                            response -> {
                                for (PbApiVersion apiVersion : response.getApiVersionsList()) {
                                    if (apiVersion.getApiKey() == ApiKeys.PUT_KV.id) {
                                        apiVersion.setMaxVersion(2);
                                    } else if (apiVersion.getApiKey() == ApiKeys.PRODUCE_LOG.id) {
                                        apiVersion.setMaxVersion(0);
                                    } else if (apiVersion.getApiKey() == ApiKeys.PREFIX_LOOKUP.id) {
                                        apiVersion.setMaxVersion(prefixLookupVersion);
                                    }
                                }
                                return response;
                            });
        }

        @Override
        public CompletableFuture<PutKvResponse> putKv(PutKvRequest request) {
            return CompletableFuture.completedFuture(new PutKvResponse());
        }

        @Override
        public CompletableFuture<ProduceLogResponse> produceLog(ProduceLogRequest request) {
            return CompletableFuture.completedFuture(new ProduceLogResponse());
        }

        @Override
        public CompletableFuture<PrefixLookupResponse> prefixLookup(PrefixLookupRequest request) {
            prefixLookups.incrementAndGet();
            return CompletableFuture.completedFuture(new PrefixLookupResponse());
        }
    }

    private static class MockMetricRegistry extends NOPMetricRegistry {

        Map<String, Metric> registeredMetrics = new HashMap<>();

        @Override
        public void register(Metric metric, String metricName, AbstractMetricGroup group) {
            registeredMetrics.put(metricName, metric);
        }

        @Override
        public void unregister(Metric metric, String metricName, AbstractMetricGroup group) {
            registeredMetrics.remove(metricName, metric);
        }
    }
}
