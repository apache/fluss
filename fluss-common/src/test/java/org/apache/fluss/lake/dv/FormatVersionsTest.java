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

package org.apache.fluss.lake.dv;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link FormatVersions}. */
class FormatVersionsTest {

    @Test
    void testKnownVersionsAreAccepted() {
        FormatVersions.check("rowPos/7/_STARTED", 1, 2);
        FormatVersions.check("rowPos/7/_STARTED", 2, 2);
    }

    @Test
    void testNewerVersionIsRejected() {
        assertThatThrownBy(() -> FormatVersions.check("rowPos/7/_STARTED", 2, 1))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Cannot read rowPos/7/_STARTED: its format version 2 is unknown;"
                                + " this Fluss version reads format versions up to 1.");
    }

    @Test
    void testUnknownOlderVersionIsRejected() {
        assertThatThrownBy(() -> FormatVersions.check("f", 0, 1))
                .hasMessageContaining("its format version 0 is unknown");
    }
}
