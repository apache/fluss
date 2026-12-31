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

package org.apache.fluss.client.utils;

import org.apache.fluss.cluster.Cluster;
import org.apache.fluss.cluster.ServerNode;
import org.apache.fluss.cluster.ServerType;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.apache.fluss.client.utils.MetadataUtils.getOneAvailableTabletServerNode;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link MetadataUtils}. */
class MetadataUtilsTest {

    @Test
    void testExcludingOnlyTabletServerReturnsNull() {
        ServerNode server = new ServerNode(1, "localhost", 9124, ServerType.TABLET_SERVER);
        Cluster cluster =
                new Cluster(
                        Collections.singletonMap(server.id(), server),
                        null,
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap());

        assertThat(getOneAvailableTabletServerNode(cluster, server::equals)).isNull();
        assertThat(getOneAvailableTabletServerNode(cluster, Collections.singleton(server.id())))
                .isNull();
        assertThat(getOneAvailableTabletServerNode(cluster, Collections.emptySet()))
                .isEqualTo(server);
    }
}
