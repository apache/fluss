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

package org.apache.fluss.flink.action.orphan.rule;

import org.apache.fluss.fs.FsPath;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link PositionIndexRule}. */
class PositionIndexRuleTest {

    private static final long CUTOFF_MS = 1_700_000_000_000L;

    private final RuleDispatcher dispatcher = new RuleDispatcher();

    @ParameterizedTest
    @ValueSource(
            strings = {
                "/lake/db/t-1/rowPos/staging/42/sst_0.sst",
                "/lake/db/t-1/rowPos/deltas/42/rowpos-delta.manifest",
                "/lake/db/t-1/rowPos/deltas/42/7/rowpos.manifest",
                "/lake/db/t-1/rowPos/deltas/42/7/0/sst_0.sst",
                "/lake/db/t-1/rowPos/deltas/42/checkpoints/0/5.sst",
                "/lake/db/t-1/rowPos/deltas/42/checkpoints/7/0/rowpos-checkpoint.manifest"
            })
    void deletesIndexFileOlderThanCutoff(String path) {
        assertThat(evaluate(path, CUTOFF_MS - 1)).isEqualTo(Decision.DELETE);
        assertThat(evaluate(path, CUTOFF_MS)).isEqualTo(Decision.DEFER);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "/lake/db/t-1/rowPos/deltas/42/0/sst_0.tmp",
                "/lake/db/t-1/rowPos/deltas/backup/0/sst_0.sst",
                "/lake/db/t-1/metadata/a.offsets",
                "/kv/rowPos/deltas-42/0/sst_0.sst"
            })
    void skipsOtherFiles(String path) {
        assertThat(evaluate(path, CUTOFF_MS - 1)).isEqualTo(Decision.SKIP_UNKNOWN);
    }

    @Test
    void keepsFileWithoutModificationTime() {
        assertThat(evaluate("/lake/db/t-1/rowPos/deltas/42/0/sst_0.sst", Long.MAX_VALUE))
                .isEqualTo(Decision.DEFER);
    }

    private Decision evaluate(String path, long modificationTime) {
        FileMeta file = new FileMeta(new FsPath("s3://bucket" + path), 1L, modificationTime);
        return dispatcher.dispatch(file).evaluate(file, BucketActiveRefs.empty(), CUTOFF_MS);
    }
}
