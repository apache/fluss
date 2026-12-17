/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.utils;

import org.apache.fluss.config.Configuration;

import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ConfigResponseParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link IcebergCatalogUtils}. */
class IcebergCatalogUtilsTest {

    private HttpServer restServer;
    private String restCatalogUri;
    private volatile ConfigResponse configResponse;

    @BeforeEach
    void startRestServer() throws IOException {
        configResponse = ConfigResponse.builder().build();
        // Serves only the /v1/config call that RESTCatalog makes on initialization.
        restServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        restServer.createContext(
                "/v1/config",
                exchange -> {
                    byte[] body =
                            ConfigResponseParser.toJson(configResponse)
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(body);
                    }
                });
        restServer.start();
        restCatalogUri = "http://127.0.0.1:" + restServer.getAddress().getPort();
    }

    @AfterEach
    void stopRestServer() {
        restServer.stop(0);
    }

    @Test
    void testAllowsRestCatalogWithoutScanPlanningMode() throws Exception {
        try (RESTCatalog catalog = createRestCatalog(restConfig())) {
            assertThat(catalog.properties()).doesNotContainKey("scan-planning-mode");
        }
    }

    @Test
    void testAllowsClientScanPlanningMode() throws Exception {
        Configuration conf = restConfig();
        conf.setString("scan-planning-mode", "client");
        try (RESTCatalog catalog = createRestCatalog(conf)) {
            assertThat(catalog.properties()).containsEntry("scan-planning-mode", "client");
        }
    }

    @Test
    void testRejectsServerDefault() {
        configResponse =
                ConfigResponse.builder().withDefault("scan-planning-mode", "SERVER").build();

        assertThatThrownBy(() -> IcebergCatalogUtils.createIcebergCatalog(restConfig()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("requires server-side scan planning")
                .hasMessageContaining("datalake.iceberg.scan-planning-mode: client");
    }

    @Test
    void testClientSettingOverridesServerDefault() throws Exception {
        configResponse =
                ConfigResponse.builder().withDefault("scan-planning-mode", "server").build();
        Configuration conf = restConfig();
        conf.setString("scan-planning-mode", "client");

        try (RESTCatalog catalog = createRestCatalog(conf)) {
            assertThat(catalog.properties()).containsEntry("scan-planning-mode", "client");
        }
    }

    @Test
    void testRejectsServerOverride() {
        configResponse =
                ConfigResponse.builder().withOverride("scan-planning-mode", "server").build();
        Configuration conf = restConfig();
        conf.setString("scan-planning-mode", "client");

        assertThatThrownBy(() -> IcebergCatalogUtils.createIcebergCatalog(conf))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("requires server-side scan planning");
    }

    @Test
    void testIgnoresNonRestCatalog() throws Exception {
        Configuration conf = new Configuration();
        conf.setString("catalog-impl", InMemoryCatalog.class.getName());
        conf.setString("scan-planning-mode", "server");

        Catalog catalog = IcebergCatalogUtils.createIcebergCatalog(conf);
        assertThat(catalog).isInstanceOf(InMemoryCatalog.class);
        ((InMemoryCatalog) catalog).close();
    }

    @Test
    void testClosesRejectedCatalog() {
        TrackingRestCatalog.CLOSE_COUNT.set(0);
        configResponse =
                ConfigResponse.builder().withOverride("scan-planning-mode", "server").build();
        Configuration conf = new Configuration();
        conf.setString("catalog-impl", TrackingRestCatalog.class.getName());
        conf.setString("uri", restCatalogUri);

        assertThatThrownBy(() -> IcebergCatalogUtils.createIcebergCatalog(conf))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(TrackingRestCatalog.CLOSE_COUNT.get()).isEqualTo(1);
    }

    private Configuration restConfig() {
        Configuration conf = new Configuration();
        conf.setString("type", "rest");
        conf.setString("uri", restCatalogUri);
        return conf;
    }

    private static RESTCatalog createRestCatalog(Configuration conf) {
        return (RESTCatalog) IcebergCatalogUtils.createIcebergCatalog(conf);
    }

    /** A {@link RESTCatalog} that counts {@link #close()} calls. */
    public static class TrackingRestCatalog extends RESTCatalog {

        static final AtomicInteger CLOSE_COUNT = new AtomicInteger();

        @Override
        public void close() throws IOException {
            CLOSE_COUNT.incrementAndGet();
            super.close();
        }
    }
}
