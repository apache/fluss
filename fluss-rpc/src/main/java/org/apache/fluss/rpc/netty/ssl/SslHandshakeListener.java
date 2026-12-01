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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.ThreadSafeSimpleCounter;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.NotSslRecordException;

import javax.annotation.concurrent.ThreadSafe;
import javax.net.ssl.SSLException;

import static org.apache.fluss.utils.ExceptionUtils.findThrowable;

/** Handles TLS handshake outcomes for a client or server listener. */
@Internal
@ThreadSafe
public final class SslHandshakeListener {
    private final Runnable checkKeyMaterial;
    private final Counter successes;
    private final Counter failures;

    /**
     * Creates a listener that requests a key material check after a TLS error and registers the
     * handshake counters in the given TLS metric group.
     */
    public SslHandshakeListener(Runnable checkKeyMaterial, MetricGroup tlsMetricGroup) {
        this.checkKeyMaterial = checkKeyMaterial;
        this.successes =
                tlsMetricGroup.counter(
                        MetricNames.TLS_HANDSHAKE_SUCCESSES, new ThreadSafeSimpleCounter());
        this.failures =
                tlsMetricGroup.counter(
                        MetricNames.TLS_HANDSHAKE_FAILURES, new ThreadSafeSimpleCounter());
    }

    /** Records a successful handshake. */
    public void handshakeSucceeded() {
        successes.inc();
    }

    /** Records a plaintext peer rejected before the TLS handshake. */
    public void plaintextPeerRejected() {
        failures.inc();
    }

    /**
     * Requests a key material check for TLS errors. A plaintext peer cannot benefit from a reload.
     *
     * @return whether the cause chain contained a TLS error
     */
    public boolean handshakeFailed(Throwable cause) {
        if (!findThrowable(cause, SSLException.class).isPresent()) {
            return false;
        }
        failures.inc();
        if (!findThrowable(cause, NotSslRecordException.class).isPresent()) {
            checkKeyMaterial.run();
        }
        return true;
    }
}
