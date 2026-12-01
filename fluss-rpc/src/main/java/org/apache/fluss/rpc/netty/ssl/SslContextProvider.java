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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.rpc.netty.ssl.SslContextFactory.LoadedContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContext;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.ExecutorThreadFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Provides the {@link SslContext} for new connections and replaces it when the keystore or
 * truststore file changes.
 *
 * <p>A context, once handed out, is never changed. A reload builds a new context and publishes it
 * with one volatile write, so open connections keep their session and new connections use the new
 * key material. A failed reload logs a warning and keeps the current context.
 *
 * <p>Three triggers check the files, all on the reload thread:
 *
 * <pre>
 * reload thread, every reload interval  -----------+
 * get(), while the certificate is near expiry  ----+--> reloadIfChanged()
 * onHandshakeFailure()  ---------------------------+
 * </pre>
 */
@Internal
@ThreadSafe
public final class SslContextProvider implements Supplier<SslContext>, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(SslContextProvider.class);

    /** The minimum time between two reloads that {@link #get} or a handshake failure trigger. */
    @VisibleForTesting static final long RELOAD_MIN_INTERVAL_MS = 10_000L;

    private static final long DAY_MS = TimeUnit.DAYS.toMillis(1);

    /** The largest near-expiry threshold. */
    private static final long MAX_NEAR_EXPIRY_MS = 7 * DAY_MS;

    /** How often to check the expiry when the periodic reload is disabled. */
    @VisibleForTesting static final long EXPIRY_CHECK_INTERVAL_MS = TimeUnit.HOURS.toMillis(1);

    /** The minimum time between two near-expiry warnings for the same certificate. */
    private static final long EXPIRY_WARNING_INTERVAL_MS = DAY_MS;

    @VisibleForTesting
    static final ScheduledThreadPoolExecutor SHARED_EXECUTOR =
            newSharedExecutor(Duration.ofMinutes(1));

    private final SslConfig config;
    private final boolean isServer;
    private final Clock clock;
    private final ScheduledExecutorService executor;
    private final Consumer<SslContext> validator;
    private final AtomicLong lastTriggeredReloadMs;
    @Nullable private final ScheduledFuture<?> periodicCheck;

    private volatile LoadedContext current;
    private volatile boolean closed;

    @GuardedBy("this")
    private long nextExpiryWarningMs = Long.MIN_VALUE;

    /** The message of the last failed reload, to log a repeated failure at DEBUG only. */
    @GuardedBy("this")
    @Nullable
    private String lastFailureMessage;

    @VisibleForTesting
    SslContextProvider(
            SslConfig config,
            boolean isServer,
            Clock clock,
            ScheduledExecutorService executor,
            Consumer<SslContext> validator) {
        this.config = config;
        this.isServer = isServer;
        this.clock = clock;
        this.executor = executor;
        this.validator = validator;
        // Throws on invalid or rejected key material, so that it still fails the process at
        // startup.
        LoadedContext initial = SslContextFactory.load(config, isServer, null).get();
        validator.accept(initial.context());
        this.current = initial;
        this.lastTriggeredReloadMs = new AtomicLong(clock.milliseconds() - RELOAD_MIN_INTERVAL_MS);
        checkExpiry();

        long reloadIntervalMs = config.reloadInterval().toMillis();
        // With reloading disabled, the periodic check only warns about expiry. It is not needed
        // without a certificate, for example on a client without a keystore.
        if (reloadIntervalMs > 0 || current.certificate() != null) {
            long checkIntervalMs =
                    reloadIntervalMs > 0 ? reloadIntervalMs : EXPIRY_CHECK_INTERVAL_MS;
            this.periodicCheck =
                    executor.scheduleWithFixedDelay(
                            this::runPeriodicCheck,
                            checkIntervalMs,
                            checkIntervalMs,
                            TimeUnit.MILLISECONDS);
        } else {
            this.periodicCheck = null;
        }
    }

    /**
     * Creates the provider of a server, from the {@code security.ssl.*} configuration.
     *
     * @param validator checks the initial and every reloaded context
     */
    public static SslContextProvider forServer(SslConfig config, Consumer<SslContext> validator) {
        return new SslContextProvider(
                config, true, SystemClock.getInstance(), SHARED_EXECUTOR, validator);
    }

    /** Creates the provider of a client, from the {@code client.security.ssl.*} configuration. */
    public static SslContextProvider forClient(SslConfig config) {
        return new SslContextProvider(
                config, false, SystemClock.getInstance(), SHARED_EXECUTOR, context -> {});
    }

    @VisibleForTesting
    static ScheduledThreadPoolExecutor newSharedExecutor(Duration keepAlive) {
        ScheduledThreadPoolExecutor executor =
                new ScheduledThreadPoolExecutor(1, new ExecutorThreadFactory("fluss-ssl-reload"));
        // A closed provider cancels its periodic check, which must not stay queued.
        executor.setRemoveOnCancelPolicy(true);
        // Stop the thread once all providers are closed. Otherwise it keeps the classes of a
        // finished Flink job in memory.
        executor.setKeepAliveTime(keepAlive.toMillis(), TimeUnit.MILLISECONDS);
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    /**
     * Returns the context for a new connection.
     *
     * <p>If the certificate expires soon, it also asks the reload thread to check the files for a
     * renewed certificate, at most once every {@link #RELOAD_MIN_INTERVAL_MS}.
     */
    @Override
    public SslContext get() {
        LoadedContext loaded = current;
        if (isNearExpiry(loaded, clock.milliseconds())) {
            triggerReload();
        }
        return loaded.context();
    }

    /**
     * Asks the reload thread to check the files for new key material after a failed TLS handshake,
     * at most once every {@link #RELOAD_MIN_INTERVAL_MS}.
     */
    public void onHandshakeFailure() {
        triggerReload();
    }

    /**
     * Returns the days until the earliest-expiring certificate in the keystore expires, rounded up.
     *
     * <p>Returns 0 or less once it has expired, and {@link Long#MAX_VALUE} without a keystore.
     */
    public long certificateDaysToExpiry() {
        X509Certificate certificate = current.certificate();
        if (certificate == null) {
            return Long.MAX_VALUE;
        }
        long remainingMs = certificate.getNotAfter().getTime() - clock.milliseconds();
        return (long) Math.ceil((double) remainingMs / DAY_MS);
    }

    /** Stops the checks of this provider. Open connections and handed-out contexts stay usable. */
    @Override
    public void close() {
        closed = true;
        if (periodicCheck != null) {
            periodicCheck.cancel(false);
        }
    }

    /** Reads the files and, when their content changed, publishes a context built from them. */
    @VisibleForTesting
    synchronized void reloadIfChanged() {
        LoadedContext previous = current;
        Optional<LoadedContext> reloaded;
        try {
            reloaded = SslContextFactory.load(config, isServer, previous.fingerprint());
            if (reloaded.isPresent()) {
                validator.accept(reloaded.get().context());
            }
        } catch (RuntimeException e) {
            if (Objects.equals(e.getMessage(), lastFailureMessage)) {
                LOG.debug("Failed again to reload the TLS key material.", e);
            } else {
                LOG.warn(
                        "Failed to reload the TLS key material from the keystore '{}' and the "
                                + "truststore '{}'. New connections keep using the key material "
                                + "loaded before.",
                        config.keystorePath(),
                        config.truststorePath(),
                        e);
            }
            lastFailureMessage = e.getMessage();
            return;
        }
        lastFailureMessage = null;
        if (!reloaded.isPresent()) {
            return;
        }
        current = reloaded.get();
        LOG.info(
                "Reloaded the TLS key material from the keystore '{}' and the truststore '{}' for "
                        + "new connections. Certificate before: {}. Certificate now: {}.",
                config.keystorePath(),
                config.truststorePath(),
                describe(previous.certificate()),
                describe(current.certificate()));
        // A new certificate that is already near expiry is reported at once.
        nextExpiryWarningMs = Long.MIN_VALUE;
        checkExpiry();
    }

    @VisibleForTesting
    boolean isNearExpiry() {
        return isNearExpiry(current, clock.milliseconds());
    }

    private void runPeriodicCheck() {
        try {
            if (!config.reloadInterval().isZero()) {
                reloadIfChanged();
            }
            checkExpiry();
        } catch (Throwable t) {
            LOG.error("Failed to check the TLS key material.", t);
        }
    }

    private synchronized void checkExpiry() {
        LoadedContext loaded = current;
        long now = clock.milliseconds();
        if (!isNearExpiry(loaded, now) || now < nextExpiryWarningMs) {
            return;
        }
        nextExpiryWarningMs = now + EXPIRY_WARNING_INTERVAL_MS;
        X509Certificate certificate = loaded.certificate();
        if (certificate.getNotAfter().getTime() <= now) {
            LOG.warn(
                    "The TLS certificate in the keystore '{}' has expired: {}. Replace the file; "
                            + "it is loaded for new connections without a restart.",
                    config.keystorePath(),
                    describe(certificate));
        } else {
            LOG.warn(
                    "The TLS certificate in the keystore '{}' expires in {} day(s): {}. Replace "
                            + "the file; it is loaded for new connections without a restart.",
                    config.keystorePath(),
                    certificateDaysToExpiry(),
                    describe(certificate));
        }
    }

    private void triggerReload() {
        if (closed || !tryAcquireReload()) {
            return;
        }
        executor.execute(this::reloadIfChanged);
    }

    /**
     * Returns true at most once per {@link #RELOAD_MIN_INTERVAL_MS}. When several threads call it
     * at the same time, only one gets true.
     */
    private boolean tryAcquireReload() {
        long now = clock.milliseconds();
        long last = lastTriggeredReloadMs.get();
        return now - last >= RELOAD_MIN_INTERVAL_MS
                && lastTriggeredReloadMs.compareAndSet(last, now);
    }

    /**
     * Near expiry starts {@code min(7 days, 1/4 of the validity period)} before the expiry, so a
     * short-lived certificate is not near expiry for its whole life.
     */
    private static boolean isNearExpiry(LoadedContext loaded, long now) {
        X509Certificate certificate = loaded.certificate();
        if (certificate == null) {
            return false;
        }
        long notBefore = certificate.getNotBefore().getTime();
        long notAfter = certificate.getNotAfter().getTime();
        long threshold = Math.min(MAX_NEAR_EXPIRY_MS, (notAfter - notBefore) / 4);
        return now >= notAfter - threshold;
    }

    private static String describe(@Nullable X509Certificate certificate) {
        if (certificate == null) {
            return "none";
        }
        return String.format(
                "subject '%s', serial number %s, expires %s",
                certificate.getSubjectX500Principal().getName(),
                certificate.getSerialNumber().toString(16),
                certificate.getNotAfter().toInstant());
    }
}
