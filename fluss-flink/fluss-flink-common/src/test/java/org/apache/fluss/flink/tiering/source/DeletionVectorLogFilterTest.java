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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;

import org.junit.jupiter.api.Test;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorLogFilter}. */
class DeletionVectorLogFilterTest {

    private static final TableBucket BUCKET = new TableBucket(1L, 0);

    @Test
    void testShouldWriteSkipsMaskedVersionsAndUpdateBefore() throws Exception {
        // k1 at 0 and k2 at 1, k1 updated at 2/3, k2 deleted at 4, k3 at 5
        DeletionVectorLogFilter filter = filter(0L, 1L);
        assertThat(filter.shouldWrite(0, ChangeType.INSERT)).isFalse();
        assertThat(filter.shouldWrite(1, ChangeType.INSERT)).isFalse();
        assertThat(filter.shouldWrite(2, ChangeType.UPDATE_BEFORE)).isFalse();
        assertThat(filter.shouldWrite(3, ChangeType.UPDATE_AFTER)).isTrue();
        assertThat(filter.shouldWrite(4, ChangeType.DELETE)).isTrue();
        assertThat(filter.shouldWrite(5, ChangeType.INSERT)).isTrue();
        filter.validateMaskCoverage();
    }

    @Test
    void testShouldWriteRejectsMaskedUpdateBeforeOrDelete() {
        assertThatThrownBy(() -> filter(0L).shouldWrite(0, ChangeType.UPDATE_BEFORE))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("-U");
        assertThatThrownBy(() -> filter(0L).shouldWrite(0, ChangeType.DELETE))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("-D");
    }

    @Test
    void testShouldWriteRejectsOffsetReadTwice() throws Exception {
        DeletionVectorLogFilter filter = filter();
        assertThat(filter.shouldWrite(3, ChangeType.INSERT)).isTrue();
        assertThatThrownBy(() -> filter.shouldWrite(3, ChangeType.INSERT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read offset 3 after offset 3");
    }

    @Test
    void testValidateMaskCoverageRejectsMaskedOffsetNotRead() throws Exception {
        DeletionVectorLogFilter filter = filter(0L, 7L);
        assertThat(filter.shouldWrite(0, ChangeType.INSERT)).isFalse();
        assertThat(filter.shouldWrite(1, ChangeType.INSERT)).isTrue();
        assertThatThrownBy(filter::validateMaskCoverage)
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("masks 2 offsets, but the split read 1 of them");
    }

    private static DeletionVectorLogFilter filter(Long... maskedOffsets) {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        for (long offset : maskedOffsets) {
            bitmap.addLong(offset);
        }
        return new DeletionVectorLogFilter(BUCKET, bitmap);
    }
}
