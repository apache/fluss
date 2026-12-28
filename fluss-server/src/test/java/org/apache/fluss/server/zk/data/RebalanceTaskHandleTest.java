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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.cluster.rebalance.RebalanceStatus;
import org.apache.fluss.fs.FsPath;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatNullPointerException;

/** Tests for {@link RebalanceTaskHandle}. */
class RebalanceTaskHandleTest {

    @Test
    void testRejectsNullRequiredFields() {
        FsPath path = new FsPath("file:///remote/rebalance/id.task");
        RebalanceStatus status = RebalanceStatus.REBALANCING;

        assertThatNullPointerException()
                .isThrownBy(() -> new RebalanceTaskHandle(null, path, status, false, "", -1L, -1L))
                .withMessageContaining("rebalanceId");
        assertThatNullPointerException()
                .isThrownBy(() -> new RebalanceTaskHandle("id", null, status, false, "", -1L, -1L))
                .withMessageContaining("taskPath");
        assertThatNullPointerException()
                .isThrownBy(() -> new RebalanceTaskHandle("id", path, null, false, "", -1L, -1L))
                .withMessageContaining("status");
        assertThatNullPointerException()
                .isThrownBy(
                        () -> new RebalanceTaskHandle("id", path, status, false, null, -1L, -1L))
                .withMessageContaining("canceledBucketBitmap");
    }
}
