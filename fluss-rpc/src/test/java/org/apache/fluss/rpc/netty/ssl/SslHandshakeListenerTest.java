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

package org.apache.fluss.rpc.netty.ssl;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.GenericMetricGroup;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBufAllocator;
import org.apache.fluss.shaded.netty4.io.netty.channel.embedded.EmbeddedChannel;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.NotSslRecordException;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslHandler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;

import java.nio.channels.ClosedChannelException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SslHandshakeListener}. */
class SslHandshakeListenerTest {

    @TempDir private Path tempDir;

    private final GenericMetricGroup metricGroup =
            new GenericMetricGroup(NOPMetricRegistry.INSTANCE, null, "tls");
    private final AtomicInteger reloadChecks = new AtomicInteger();

    private final SslHandshakeListener listener =
            new SslHandshakeListener(reloadChecks::incrementAndGet, metricGroup);

    @Test
    void testTlsErrorIsCountedAndChecksTheFiles() {
        assertThat(
                        listener.handshakeFailed(
                                new IllegalStateException(
                                        new SSLHandshakeException("certificate_unknown"))))
                .isTrue();
        assertThat(
                        listener.handshakeFailed(
                                new SSLException("Received fatal alert: bad_certificate")))
                .isTrue();

        assertThat(count(MetricNames.TLS_HANDSHAKE_FAILURES)).isEqualTo(2);
        assertThat(reloadChecks).hasValue(2);
    }

    @Test
    void testPlaintextPeerIsCountedWithoutCheckingTheFiles() {
        // The server rejects a plaintext client before the handshake starts.
        listener.plaintextPeerRejected();
        // The client reports a plaintext server as a failed handshake with this cause.
        assertThat(listener.handshakeFailed(new NotSslRecordException("not a TLS record")))
                .isTrue();

        assertThat(count(MetricNames.TLS_HANDSHAKE_FAILURES)).isEqualTo(2);
        assertThat(reloadChecks).hasValue(0);
    }

    @Test
    void testSuccessIsCounted() {
        listener.handshakeSucceeded();

        assertThat(count(MetricNames.TLS_HANDSHAKE_SUCCESSES)).isOne();
        assertThat(count(MetricNames.TLS_HANDSHAKE_FAILURES)).isZero();
    }

    @Test
    void testChannelClosedDuringHandshakeIsNotCounted() throws Exception {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(
                conf,
                TestSslUtils.createKeyStore(
                        tempDir, "keystore.jks", TestSslUtils.generateCertificate("localhost")),
                null);
        SslContext serverContext = SslContextFactory.createServerSslContext(conf).get();
        SslHandler handler =
                SslContextFactory.createServerSslHandler(
                        serverContext, ByteBufAllocator.DEFAULT, false);
        // The channel is active at once, so the server handshake has started. A TCP health probe
        // then closes the connection without sending a byte.
        EmbeddedChannel channel = new EmbeddedChannel(handler);
        channel.close();

        // Netty fails the handshake with a ClosedChannelException and attaches the TLS error only
        // as a suppressed exception, which the cause chain does not include.
        Throwable cause = handler.handshakeFuture().cause();
        assertThat(cause).isInstanceOf(ClosedChannelException.class).hasNoCause();
        assertThat(cause.getSuppressed())
                .anySatisfy(
                        suppressed ->
                                assertThat(suppressed).isInstanceOf(SSLHandshakeException.class));

        assertThat(listener.handshakeFailed(cause)).isFalse();
        assertThat(count(MetricNames.TLS_HANDSHAKE_FAILURES)).isZero();
        assertThat(reloadChecks).hasValue(0);
    }

    private long count(String name) {
        return ((Counter) metricGroup.getMetrics().get(name)).getCount();
    }
}
