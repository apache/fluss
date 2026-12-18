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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.SslContext;
import org.apache.fluss.shaded.netty4.io.netty.handler.ssl.util.SelfSignedCertificate;
import org.apache.fluss.testutils.common.ManuallyTriggeredScheduledExecutorService;
import org.apache.fluss.utils.clock.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Date;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link SslContextProvider}. */
class SslContextProviderTest {

    private static final long DAY_MS = TimeUnit.DAYS.toMillis(1);

    @TempDir private Path tempDir;

    /** Whole seconds, since X.509 stores the validity in seconds. */
    private final long now = System.currentTimeMillis() / 1000 * 1000;

    private final ManualClock clock = new ManualClock(now);
    private final ManuallyTriggeredScheduledExecutorService executor =
            new ManuallyTriggeredScheduledExecutorService();

    private Path keyStore;
    private SslContextProvider provider;

    @BeforeEach
    void setup() throws Exception {
        keyStore = writeKeyStore("keystore.jks", certificate(30, 10));
    }

    @AfterEach
    void teardown() {
        if (provider != null) {
            provider.close();
        }
    }

    @Test
    void testUnchangedFilesKeepTheContext() {
        provider = serverProvider(Duration.ofMinutes(5));
        SslContext context = provider.get();

        executor.triggerPeriodicScheduledTasks();
        provider.onHandshakeFailure();

        assertThat(provider.get()).isSameAs(context);
    }

    @Test
    void testInPlaceRewriteIsLoaded() throws Exception {
        provider = serverProvider(Duration.ofMinutes(5));
        SslContext context = provider.get();

        writeKeyStore("keystore.jks", certificate(1, 60));
        executor.triggerPeriodicScheduledTasks();

        assertThat(provider.get()).isNotSameAs(context);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(60);
    }

    @Test
    void testSymbolicLinkSwapIsLoaded() throws Exception {
        // The layout of a Kubernetes secret volume: keystore.jks -> ..data/keystore.jks, and an
        // update replaces the ..data link with one to a new directory.
        Path firstVersion = Files.createDirectory(tempDir.resolve("..v1"));
        TestSslUtils.createKeyStore(firstVersion, "keystore.jks", certificate(30, 10));
        Path dataLink = Files.createSymbolicLink(tempDir.resolve("..data"), firstVersion);
        keyStore =
                Files.createSymbolicLink(
                        tempDir.resolve("secret-keystore.jks"), dataLink.resolve("keystore.jks"));
        provider = serverProvider(Duration.ofMinutes(5));
        SslContext context = provider.get();

        Path secondVersion = Files.createDirectory(tempDir.resolve("..v2"));
        TestSslUtils.createKeyStore(secondVersion, "keystore.jks", certificate(1, 60));
        Path newLink = Files.createSymbolicLink(tempDir.resolve("..data_tmp"), secondVersion);
        Files.move(newLink, dataLink, StandardCopyOption.ATOMIC_MOVE);
        executor.triggerPeriodicScheduledTasks();

        assertThat(provider.get()).isNotSameAs(context);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(60);
    }

    @Test
    void testCorruptStoreKeepsTheContextUntilAValidStoreArrives() throws Exception {
        provider = serverProvider(Duration.ofMinutes(5));
        SslContext context = provider.get();

        Files.write(keyStore, "not a keystore".getBytes(StandardCharsets.UTF_8));
        executor.triggerPeriodicScheduledTasks();
        assertThat(provider.get()).isSameAs(context);

        Files.delete(keyStore);
        executor.triggerPeriodicScheduledTasks();
        assertThat(provider.get()).isSameAs(context);

        writeKeyStore("keystore.jks", certificate(1, 60));
        executor.triggerPeriodicScheduledTasks();
        assertThat(provider.get()).isNotSameAs(context);
    }

    @Test
    void testRejectedKeyMaterialIsNotLoadedUntilItPasses() throws Exception {
        AtomicBoolean reject = new AtomicBoolean(false);
        provider =
                new SslContextProvider(
                        SslConfig.fromServerConfig(serverConf(Duration.ofMinutes(5))).get(),
                        true,
                        clock,
                        executor,
                        context -> {
                            if (reject.get()) {
                                throw new IllegalConfigurationException("rejected");
                            }
                        });
        SslContext context = provider.get();

        reject.set(true);
        writeKeyStore("keystore.jks", certificate(1, 60));
        executor.triggerPeriodicScheduledTasks();
        assertThat(provider.get()).isSameAs(context);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(10);

        // The files are unchanged, but they were never accepted, so the next check retries.
        reject.set(false);
        executor.triggerPeriodicScheduledTasks();
        assertThat(provider.get()).isNotSameAs(context);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(60);
    }

    @Test
    void testReplacedPemFilesAreLoaded() throws Exception {
        SelfSignedCertificate first = certificate(30, 10);
        Path[] pem = TestSslUtils.writePemFiles(tempDir, "tls", first);
        provider = pemServerProvider(pem);
        SslContext context = provider.get();

        TestSslUtils.writePemFiles(tempDir, "tls", certificate(1, 60));
        executor.triggerPeriodicScheduledTasks();

        assertThat(provider.get()).isNotSameAs(context);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(60);
    }

    @Test
    void testHalfReplacedPemPairKeepsTheContextUntilTheKeyArrives() throws Exception {
        Path[] pem = TestSslUtils.writePemFiles(tempDir, "tls", certificate(30, 10));
        provider = pemServerProvider(pem);
        SslContext context = provider.get();

        // A check that runs between the replacement of the two files reads a new certificate
        // with the old key.
        SelfSignedCertificate renewed = certificate(1, 60);
        TestSslUtils.writeCertificatesPem(tempDir, "tls.crt", renewed.cert());
        executor.triggerPeriodicScheduledTasks();
        assertThat(provider.get()).isSameAs(context);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(10);

        TestSslUtils.writePkcs8KeyPem(tempDir, "tls.key", renewed.key());
        executor.triggerPeriodicScheduledTasks();
        assertThat(provider.get()).isNotSameAs(context);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(60);
    }

    @Test
    void testInvalidStoreFailsTheConstructor() throws Exception {
        Files.write(keyStore, "not a keystore".getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> serverProvider(Duration.ofMinutes(5)))
                .isInstanceOf(FlussRuntimeException.class)
                .hasMessageContaining("Failed to read the server keystore");
    }

    @Test
    void testZeroIntervalDisablesPollingButNotHandshakeFailureReload() throws Exception {
        provider = serverProvider(Duration.ZERO);
        SslContext context = provider.get();
        // Only the hourly expiry check is scheduled.
        assertThat(executor.getAllPeriodicScheduledTask()).hasSize(1);

        writeKeyStore("keystore.jks", certificate(1, 60));
        executor.triggerPeriodicScheduledTasks();
        assertThat(provider.get()).isSameAs(context);

        provider.onHandshakeFailure();
        executor.triggerAll();
        assertThat(provider.get()).isNotSameAs(context);
    }

    @Test
    void testHandshakeFailureReloadsOnTheReloadThread() throws Exception {
        provider = serverProvider(Duration.ZERO);
        SslContext context = provider.get();
        writeKeyStore("keystore.jks", certificate(1, 60));

        provider.onHandshakeFailure();
        // The calling thread, a Netty event loop, does not read the files.
        assertThat(provider.get()).isSameAs(context);

        executor.triggerAll();
        assertThat(provider.get()).isNotSameAs(context);
    }

    @Test
    void testClientWithoutKeystoreAndZeroIntervalSchedulesNothing() throws Exception {
        Configuration conf = new Configuration();
        TestSslUtils.setClientSslConfig(
                conf,
                TestSslUtils.createTrustStore(tempDir, "truststore.jks", certificate(30, 10)),
                null);
        conf.set(ConfigOptions.CLIENT_SSL_RELOAD_INTERVAL, Duration.ZERO);

        provider =
                new SslContextProvider(
                        SslConfig.fromClientConfig(conf).get(),
                        false,
                        clock,
                        executor,
                        context -> {});

        assertThat(executor.getAllScheduledTasks()).isEmpty();
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(Long.MAX_VALUE);
        assertThat(provider.isNearExpiry()).isFalse();
    }

    @Test
    void testHandshakeFailureReloadIsRateLimited() throws Exception {
        provider = serverProvider(Duration.ZERO);

        writeKeyStore("keystore.jks", certificate(1, 60));
        provider.onHandshakeFailure();
        executor.triggerAll();
        SslContext first = provider.get();
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(60);

        writeKeyStore("keystore.jks", certificate(1, 90));
        clock.advanceTime(SslContextProvider.RELOAD_MIN_INTERVAL_MS - 1, TimeUnit.MILLISECONDS);
        provider.onHandshakeFailure();
        assertThat(executor.numQueuedRunnables()).isZero();
        assertThat(provider.get()).isSameAs(first);

        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        provider.onHandshakeFailure();
        executor.triggerAll();
        assertThat(provider.get()).isNotSameAs(first);
    }

    @Test
    void testDaysToExpiryRoundsUp() {
        provider = serverProvider(Duration.ZERO);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(10);

        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(10);

        clock.advanceTime(10 * DAY_MS - 1, TimeUnit.MILLISECONDS);
        assertThat(provider.certificateDaysToExpiry()).isZero();

        clock.advanceTime(DAY_MS, TimeUnit.MILLISECONDS);
        assertThat(provider.certificateDaysToExpiry()).isEqualTo(-1);
    }

    @Test
    void testNearExpiryTriggersReloadOnGet() throws Exception {
        provider = serverProvider(Duration.ZERO);
        SslContext context = provider.get();
        writeKeyStore("keystore.jks", certificate(1, 60));

        // 10 days left: not near expiry, so get() does not look at the files.
        assertThat(provider.isNearExpiry()).isFalse();
        assertThat(provider.get()).isSameAs(context);

        // 7 days left.
        clock.advanceTime(3 * DAY_MS, TimeUnit.MILLISECONDS);
        assertThat(provider.isNearExpiry()).isTrue();
        // This connection still gets the old context. The reload thread then loads the new one.
        assertThat(provider.get()).isSameAs(context);
        executor.triggerAll();

        assertThat(provider.get()).isNotSameAs(context);
        assertThat(provider.isNearExpiry()).isFalse();
    }

    @Test
    void testNearExpiryThresholdIsAQuarterOfAShortValidity() throws Exception {
        // valid for 24 hours, so the threshold is 6 hours instead of 7 days.
        writeKeyStore(
                "keystore.jks",
                TestSslUtils.generateCertificate(
                        "localhost", new Date(now), new Date(now + DAY_MS)));
        provider = serverProvider(Duration.ZERO);
        assertThat(provider.isNearExpiry()).isFalse();

        clock.advanceTime(18 * TimeUnit.HOURS.toMillis(1) - 1, TimeUnit.MILLISECONDS);
        assertThat(provider.isNearExpiry()).isFalse();

        clock.advanceTime(1, TimeUnit.MILLISECONDS);
        assertThat(provider.isNearExpiry()).isTrue();
    }

    @Test
    void testCloseStopsTheChecksOfTheProvider() throws Exception {
        provider = serverProvider(Duration.ofMinutes(5));
        writeKeyStore("keystore.jks", certificate(1, 60));

        provider.close();
        provider.onHandshakeFailure();

        assertThat(executor.getActivePeriodicScheduledTask()).isEmpty();
        assertThat(executor.numQueuedRunnables()).isZero();
        // The executor may be shared by other providers.
        assertThat(executor.isShutdown()).isFalse();
    }

    @Test
    void testReloadThreadEndsWithoutProviders() {
        ScheduledThreadPoolExecutor shared =
                SslContextProvider.newSharedExecutor(Duration.ofMillis(10));
        SslConfig config = SslConfig.fromServerConfig(serverConf(Duration.ofMinutes(5))).get();
        try {
            new SslContextProvider(config, true, clock, shared, context -> {}).close();
            retry(Duration.ofSeconds(30), () -> assertThat(shared.getPoolSize()).isZero());

            // A new provider starts the thread again.
            provider = new SslContextProvider(config, true, clock, shared, context -> {});
            assertThat(shared.getPoolSize()).isOne();
        } finally {
            shared.shutdownNow();
        }
    }

    @Test
    void testDocumentedZeroIntervalParses() {
        Configuration conf = serverConf(Duration.ofMinutes(5));
        conf.setString(ConfigOptions.SERVER_SSL_RELOAD_INTERVAL.key(), "0 ms");

        assertThat(SslConfig.fromServerConfig(conf).get().reloadInterval()).isZero();
    }

    @Test
    void testSubMillisecondIntervalIsRejected() {
        Configuration conf = serverConf(Duration.ofNanos(500_000));

        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_RELOAD_INTERVAL.key());
    }

    @Test
    void testNegativeIntervalIsRejected() {
        Configuration conf = serverConf(Duration.ofSeconds(-1));
        assertThatThrownBy(() -> SslConfig.fromServerConfig(conf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.SERVER_SSL_RELOAD_INTERVAL.key());

        Configuration clientConf = new Configuration();
        TestSslUtils.setClientSslConfig(clientConf, null, null);
        clientConf.set(ConfigOptions.CLIENT_SSL_RELOAD_INTERVAL, Duration.ofSeconds(-1));
        assertThatThrownBy(() -> SslConfig.fromClientConfig(clientConf))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(ConfigOptions.CLIENT_SSL_RELOAD_INTERVAL.key());
    }

    private SslContextProvider serverProvider(Duration reloadInterval) {
        return new SslContextProvider(
                SslConfig.fromServerConfig(serverConf(reloadInterval)).get(),
                true,
                clock,
                executor,
                context -> {});
    }

    private SslContextProvider pemServerProvider(Path[] pem) {
        Configuration conf = new Configuration();
        TestSslUtils.setServerPemConfig(conf, pem[0], pem[1], pem[2]);
        conf.set(ConfigOptions.SERVER_SSL_RELOAD_INTERVAL, Duration.ofMinutes(5));
        return new SslContextProvider(
                SslConfig.fromServerConfig(conf).get(), true, clock, executor, context -> {});
    }

    private Configuration serverConf(Duration reloadInterval) {
        Configuration conf = new Configuration();
        TestSslUtils.setServerSslConfig(conf, keyStore, null);
        conf.set(ConfigOptions.SERVER_SSL_RELOAD_INTERVAL, reloadInterval);
        return conf;
    }

    /** A certificate that became valid {@code daysAgo} and expires in {@code daysLeft}. */
    private SelfSignedCertificate certificate(int daysAgo, int daysLeft) throws Exception {
        return TestSslUtils.generateCertificate(
                "localhost", new Date(now - daysAgo * DAY_MS), new Date(now + daysLeft * DAY_MS));
    }

    private Path writeKeyStore(String fileName, SelfSignedCertificate cert) throws Exception {
        return TestSslUtils.createKeyStore(tempDir, fileName, cert);
    }
}
