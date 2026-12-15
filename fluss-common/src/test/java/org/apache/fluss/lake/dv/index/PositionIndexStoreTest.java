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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.lake.dv.index.PositionIndexStore.ChainEntry;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the values of {@link PositionIndexStore}. */
class PositionIndexStoreTest {

    private static final String MANIFEST = "rowPos/10/recovery.manifest";

    @Test
    void testChainEntryEquality() {
        ChainEntry entry = new ChainEntry(-1, 100, MANIFEST);

        assertThat(entry)
                .isEqualTo(new ChainEntry(-1, 100, MANIFEST))
                .hasSameHashCodeAs(new ChainEntry(-1, 100, MANIFEST))
                .isNotEqualTo(new ChainEntry(5, 100, MANIFEST))
                .isNotEqualTo(new ChainEntry(-1, 101, MANIFEST))
                .isNotEqualTo(new ChainEntry(-1, 100, "rowPos/11/recovery.manifest"))
                .isNotEqualTo(MANIFEST)
                .hasToString("-1->100 (rowPos/10/recovery.manifest)");
    }
}
