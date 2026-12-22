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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;

import org.junit.jupiter.api.Test;

import static org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorTestUtils.bitmap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorLogFilter}. */
class DeletionVectorLogFilterTest {

    private static final TableBucket BUCKET = new TableBucket(1L, 0);

    @Test
    void testShouldKeepSkipsMaskedVersionsAndUpdateBefore() throws Exception {
        // k1 at 0 and k2 at 1, k1 updated at 2/3, k2 deleted at 4, k3 at 5
        DeletionVectorLogFilter filter = filter(0L, 1L);
        assertThat(filter.shouldKeep(0, ChangeType.INSERT)).isFalse();
        assertThat(filter.shouldKeep(1, ChangeType.INSERT)).isFalse();
        assertThat(filter.shouldKeep(2, ChangeType.UPDATE_BEFORE)).isFalse();
        assertThat(filter.shouldKeep(3, ChangeType.UPDATE_AFTER)).isTrue();
        assertThat(filter.shouldKeep(4, ChangeType.DELETE)).isTrue();
        assertThat(filter.shouldKeep(5, ChangeType.INSERT)).isTrue();
        filter.validateMaskCoverage();
    }

    @Test
    void testShouldKeepRejectsMaskedUpdateBeforeOrDelete() {
        assertThatThrownBy(() -> filter(0L).shouldKeep(0, ChangeType.UPDATE_BEFORE))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("-U");
        assertThatThrownBy(() -> filter(0L).shouldKeep(0, ChangeType.DELETE))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("-D");
    }

    @Test
    void testShouldKeepRejectsOffsetReadTwice() throws Exception {
        DeletionVectorLogFilter filter = filter();
        assertThat(filter.shouldKeep(3, ChangeType.INSERT)).isTrue();
        assertThatThrownBy(() -> filter.shouldKeep(3, ChangeType.INSERT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read offset 3 after offset 3");
    }

    @Test
    void testValidateMaskCoverageRejectsMaskedOffsetNotRead() throws Exception {
        DeletionVectorLogFilter filter = filter(0L, 7L);
        assertThat(filter.shouldKeep(0, ChangeType.INSERT)).isFalse();
        assertThat(filter.shouldKeep(1, ChangeType.INSERT)).isTrue();
        assertThatThrownBy(filter::validateMaskCoverage)
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("masks 2 offsets, but the split read 1 of them");
    }

    @Test
    void testRejectInvalidLogDeletionVector() {
        assertThatThrownBy(() -> new DeletionVectorLogFilter(BUCKET, 5, 10, bitmap(4L)))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("outside [5, 10)");
        assertThatThrownBy(() -> new DeletionVectorLogFilter(BUCKET, 5, 10, bitmap(10L)))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("outside [5, 10)");
        assertThatThrownBy(() -> new DeletionVectorLogFilter(BUCKET, 5, 10, new byte[] {1}))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("is not a bitmap");
    }

    private static DeletionVectorLogFilter filter(long... maskedOffsets) throws Exception {
        return new DeletionVectorLogFilter(BUCKET, 0, 10, bitmap(maskedOffsets));
    }
}
