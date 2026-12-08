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

package org.apache.fluss.server.tablet;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.server.kv.KvCloseMode;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for the shutdown ordering of {@link TabletServer}. */
final class TabletServerShutdownTest {

    @Test
    void testQuiescesTabletUsersBeforeClosingTabletManagers() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLET_SERVER_ID, 0);
        conf.setString(ConfigOptions.REMOTE_DATA_DIR, DEFAULT_REMOTE_DATA_DIR);
        TestingTabletServer server = new TestingTabletServer(conf);
        server.forwardingDrainFuture = new CompletableFuture<>();
        ExecutorService shutdownExecutor = Executors.newSingleThreadExecutor();
        Future<CompletableFuture<Void>> stopServicesInvocation =
                shutdownExecutor.submit(server::stopServices);

        try {
            assertThat(server.awaitRpcShutdownStarted()).isTrue();
            assertThat(server.getShutdownEvents()).containsExactly("rpc-started");

            server.completeRpcShutdown();
            assertThat(server.forwardingDrainStarted.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(server.getShutdownEvents())
                    .endsWith("forwarding-stop", "rpc-client", "forwarding-await");
            assertThat(stopServicesInvocation).isNotDone();
            assertThat(server.getKvCloseMode()).isNull();
            server.forwardingDrainFuture.complete(null);
            stopServicesInvocation.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);

            server.assertManagersClosedInOrder();
        } finally {
            server.completeRpcShutdown();
            server.forwardingDrainFuture.complete(null);
            shutdownExecutor.shutdownNow();
        }
    }

    @Test
    void testClosesTabletManagersWhenReplicaManagerShutdownFails() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLET_SERVER_ID, 0);
        conf.setString(ConfigOptions.REMOTE_DATA_DIR, DEFAULT_REMOTE_DATA_DIR);
        TestingTabletServer server = new TestingTabletServer(conf);
        server.completeRpcShutdown();
        server.failReplicaManagerShutdown();

        assertThatThrownBy(() -> server.stopServices().get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(FlussRuntimeException.class);
        server.assertManagersClosedInOrder();
    }

    @Test
    void testRetainsTabletMemoryWhenForwardingStillOwnsSourcePayloads() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLET_SERVER_ID, 0);
        conf.setString(ConfigOptions.REMOTE_DATA_DIR, DEFAULT_REMOTE_DATA_DIR);
        TestingTabletServer server = new TestingTabletServer(conf);
        server.forwardingPayloadsReleased = false;
        server.completeRpcShutdown();

        assertThatThrownBy(() -> server.stopServices().get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Kafka forwarding still owns source data");
        assertThat(server.getShutdownEvents()).endsWith("forwarding-await", "forwarding-drained");
        assertThat(server.getKvCloseMode()).isNull();
    }

    @Test
    void testRetainsTabletMemoryWhenRpcHandlersFailToDrain() throws Exception {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLET_SERVER_ID, 0);
        conf.setString(ConfigOptions.REMOTE_DATA_DIR, DEFAULT_REMOTE_DATA_DIR);
        TestingTabletServer server = new TestingTabletServer(conf);
        server.rpcShutdownFuture.completeExceptionally(
                new FlussRuntimeException("Expected protocol handler shutdown failure."));

        assertThatThrownBy(() -> server.stopServices().get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("Expected protocol handler shutdown failure");
        assertThat(server.getShutdownEvents()).endsWith("forwarding-await", "forwarding-drained");
        assertThat(server.getKvCloseMode()).isNull();
    }

    private static final class TestingTabletServer extends TabletServer {
        private final CompletableFuture<Void> rpcShutdownFuture = new CompletableFuture<>();
        private final CountDownLatch rpcShutdownStarted = new CountDownLatch(1);
        private final CountDownLatch forwardingDrainStarted = new CountDownLatch(1);
        private final List<String> shutdownEvents = new CopyOnWriteArrayList<>();
        private CompletableFuture<Void> forwardingDrainFuture =
                CompletableFuture.completedFuture(null);
        private boolean failReplicaManagerShutdown;
        private boolean forwardingPayloadsReleased = true;
        private KvCloseMode kvCloseMode;

        private TestingTabletServer(Configuration conf) {
            super(conf);
        }

        @Override
        boolean areForwardingPayloadsReleased() {
            return forwardingPayloadsReleased;
        }

        @Override
        void stopLogForwarding() {
            shutdownEvents.add("forwarding-stop");
        }

        @Override
        void shutdownRpcClient() {
            shutdownEvents.add("rpc-client");
        }

        @Override
        void awaitLogForwarding() throws Exception {
            shutdownEvents.add("forwarding-await");
            forwardingDrainStarted.countDown();
            forwardingDrainFuture.get(10, TimeUnit.SECONDS);
            shutdownEvents.add("forwarding-drained");
        }

        @Override
        CompletableFuture<Void> shutdownRpcServer() {
            shutdownEvents.add("rpc-started");
            rpcShutdownStarted.countDown();
            return rpcShutdownFuture.whenComplete(
                    (ignored, throwable) -> shutdownEvents.add("rpc-completed"));
        }

        @Override
        void shutdownReplicaManager() {
            shutdownEvents.add("replica-manager");
            if (failReplicaManagerShutdown) {
                throw new FlussRuntimeException("Expected replica manager shutdown failure.");
            }
        }

        @Override
        void shutdownKvManager(KvCloseMode closeMode) {
            shutdownEvents.add("tablet-managers");
            kvCloseMode = closeMode;
        }

        private boolean awaitRpcShutdownStarted() throws InterruptedException {
            return rpcShutdownStarted.await(10, TimeUnit.SECONDS);
        }

        private void completeRpcShutdown() {
            rpcShutdownFuture.complete(null);
        }

        private void failReplicaManagerShutdown() {
            failReplicaManagerShutdown = true;
        }

        private void assertManagersClosedInOrder() {
            assertThat(shutdownEvents)
                    .containsExactly(
                            "rpc-started",
                            "rpc-completed",
                            "forwarding-stop",
                            "rpc-client",
                            "forwarding-await",
                            "forwarding-drained",
                            "replica-manager",
                            "tablet-managers");
            assertThat(kvCloseMode).isEqualTo(KvCloseMode.DISCARD_UNPERSISTED_STATE);
        }

        private List<String> getShutdownEvents() {
            return shutdownEvents;
        }

        private KvCloseMode getKvCloseMode() {
            return kvCloseMode;
        }
    }
}
