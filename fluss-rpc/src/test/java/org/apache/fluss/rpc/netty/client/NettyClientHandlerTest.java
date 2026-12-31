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

import org.apache.fluss.exception.AuthenticationException;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.groups.GenericMetricGroup;
import org.apache.fluss.metrics.registry.NOPMetricRegistry;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.netty.ssl.SslHandshakeListener;
import org.apache.fluss.rpc.protocol.ApiMethod;
import org.apache.fluss.rpc.protocol.ResponseType;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;
import org.apache.fluss.shaded.netty4.io.netty.channel.embedded.EmbeddedChannel;
import org.apache.fluss.shaded.netty4.io.netty.handler.codec.DecoderException;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslHandshakeCompletionEvent;

import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLException;

import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.fluss.rpc.protocol.MessageCodec.RESPONSE_HEADER_LENGTH;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link NettyClientHandler}. */
class NettyClientHandlerTest {

    private final GenericMetricGroup tlsMetricGroup =
            new GenericMetricGroup(NOPMetricRegistry.INSTANCE, null, "tls");
    private final AtomicInteger reloadChecks = new AtomicInteger();
    private final SslHandshakeListener listener =
            new SslHandshakeListener(reloadChecks::incrementAndGet, tlsMetricGroup);

    @Test
    void testHandshakeFailureWithoutMessage() {
        List<Throwable> failures = new ArrayList<>();
        EmbeddedChannel channel =
                new EmbeddedChannel(new NettyClientHandler(new FailureCollector(failures), null));

        channel.pipeline()
                .fireUserEventTriggered(
                        new SslHandshakeCompletionEvent(new SSLException((String) null)));

        assertThat(failures).hasSize(1);
        assertThat(failures.get(0))
                .isInstanceOf(AuthenticationException.class)
                .hasMessageContaining("failed: javax.net.ssl.SSLException")
                .hasMessageNotContaining("null");
        channel.close();
    }

    @Test
    void testChannelClosedDuringHandshakeStaysRetriable() {
        List<Throwable> failures = new ArrayList<>();
        EmbeddedChannel channel =
                new EmbeddedChannel(new NettyClientHandler(new FailureCollector(failures), null));

        channel.pipeline()
                .fireUserEventTriggered(
                        new SslHandshakeCompletionEvent(new ClosedChannelException()));

        // the later channelInactive reports the close as a retriable failure.
        assertThat(failures).isEmpty();
        channel.close();
    }

    @Test
    void testTlsErrorBeforeResponseIsCountedOnceAsHandshakeFailure() {
        List<Throwable> failures = new ArrayList<>();
        EmbeddedChannel channel =
                new EmbeddedChannel(
                        new NettyClientHandler(new FailureCollector(failures), listener));

        // With TLS 1.3 the server rejects a client certificate with an alert that arrives as an
        // exception, after the handshake of the client has completed.
        SSLException rejection = new SSLException("Received fatal alert: bad_certificate");
        channel.pipeline().fireExceptionCaught(new DecoderException(rejection));
        channel.pipeline().fireExceptionCaught(new DecoderException(rejection));

        assertThat(failures)
                .hasSize(2)
                .allSatisfy(
                        failure ->
                                assertThat(failure)
                                        .isInstanceOf(AuthenticationException.class)
                                        .hasCause(rejection));
        assertThat(handshakeFailures()).isOne();
        assertThat(reloadChecks).hasValue(1);
        channel.close();
    }

    @Test
    void testTlsErrorAfterResponseIsNotAHandshakeFailure() {
        List<Throwable> failures = new ArrayList<>();
        EmbeddedChannel channel =
                new EmbeddedChannel(
                        new NettyClientHandler(new FailureCollector(failures), listener));
        // any response frame: the server accepted the connection.
        channel.writeInbound(
                Unpooled.buffer()
                        .writeInt(RESPONSE_HEADER_LENGTH)
                        .writeByte(ResponseType.SUCCESS_RESPONSE.id)
                        .writeInt(1));

        Throwable cause = new DecoderException(new SSLException("bad record MAC"));
        channel.pipeline().fireExceptionCaught(cause);

        assertThat(failures).containsExactly(cause);
        assertThat(handshakeFailures()).isZero();
        assertThat(reloadChecks).hasValue(0);
        channel.close();
    }

    private long handshakeFailures() {
        return ((Counter) tlsMetricGroup.getMetrics().get(MetricNames.TLS_HANDSHAKE_FAILURES))
                .getCount();
    }

    /** Records the failures that reach the callback; the request callbacks are unused here. */
    private static final class FailureCollector implements ClientHandlerCallback {
        private final List<Throwable> failures;

        FailureCollector(List<Throwable> failures) {
            this.failures = failures;
        }

        @Override
        public ApiMethod getRequestApiMethod(int requestId) {
            return null;
        }

        @Override
        public void onRequestResult(int requestId, ApiMessage response) {}

        @Override
        public void onRequestFailure(int requestId, Throwable cause) {}

        @Override
        public void onFailure(Throwable cause) {
            failures.add(cause);
        }
    }
}
