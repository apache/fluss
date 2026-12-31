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

package org.apache.fluss.rpc.netty.server;

import org.apache.fluss.cluster.ServerType;
import org.apache.fluss.metrics.util.NOPMetricsGroup;
import org.apache.fluss.rpc.protocol.ApiManager;
import org.apache.fluss.security.auth.PlainTextAuthenticationPlugin.PlainTextServerAuthenticator;
import org.apache.fluss.shaded.netty4.io.netty.channel.Channel;
import org.apache.fluss.shaded.netty4.io.netty.channel.ChannelInitializer;
import org.apache.fluss.shaded.netty4.io.netty.channel.embedded.EmbeddedChannel;

import java.net.InetSocketAddress;
import java.net.SocketAddress;

/** An embedded Fluss channel with its own request FIFO and a loopback peer. */
public final class TestingFlussChannel extends EmbeddedChannel {

    TestingFlussChannel(RequestChannel worker) {
        this(
                worker,
                true,
                RequestsMetrics.createCoordinatorServerRequestMetrics(
                        NOPMetricsGroup.newInstance()));
    }

    /** Creates a Fluss channel with the given listener and metrics settings. */
    public TestingFlussChannel(RequestChannel worker, boolean internal, RequestsMetrics metrics) {
        super(
                new ChannelInitializer<Channel>() {
                    @Override
                    protected void initChannel(Channel ch) {
                        ch.pipeline()
                                .addLast(
                                        new NettyServerHandler(
                                                worker.newConnection(ch),
                                                new ApiManager(ServerType.TABLET_SERVER),
                                                "FLUSS",
                                                internal,
                                                metrics,
                                                new PlainTextServerAuthenticator()));
                    }
                });
    }

    @Override
    protected SocketAddress remoteAddress0() {
        return new InetSocketAddress("127.0.0.1", 8080);
    }

    @Override
    protected SocketAddress localAddress0() {
        return new InetSocketAddress("127.0.0.1", 18080);
    }
}
