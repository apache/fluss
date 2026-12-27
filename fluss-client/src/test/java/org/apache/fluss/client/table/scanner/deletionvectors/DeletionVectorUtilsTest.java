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

import org.junit.jupiter.api.Test;

import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;

import static org.apache.fluss.client.table.scanner.deletionvectors.DeletionVectorTestUtils.bitmap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DeletionVectorUtils}. */
class DeletionVectorUtilsTest {

    private static final TableBucket BUCKET = new TableBucket(1L, 0);

    @Test
    void testGetDeletedRowPositions() throws Exception {
        PrimitiveIterator.OfLong positions =
                DeletionVectorUtils.getDeletedRowPositions(BUCKET, "f1", bitmap(7, 3));
        assertThat(positions.nextLong()).isEqualTo(3);
        assertThat(positions.nextLong()).isEqualTo(7);
        assertThat(positions.hasNext()).isFalse();
        assertThatThrownBy(positions::nextLong).isInstanceOf(NoSuchElementException.class);
    }

    @Test
    void testDeserialize() throws Exception {
        assertThat(DeletionVectorUtils.deserialize(BUCKET, null, null).isEmpty()).isTrue();
        assertThat(DeletionVectorUtils.deserialize(BUCKET, null, bitmap()).isEmpty()).isTrue();

        // an empty array is not a serialized bitmap
        for (byte[] malformed : new byte[][] {{}, {1}}) {
            assertThatThrownBy(() -> DeletionVectorUtils.deserialize(BUCKET, null, malformed))
                    .isInstanceOf(DeletionVectorsMismatchException.class)
                    .hasMessageContaining("The log deletion vector of bucket " + BUCKET)
                    .cause()
                    .isNotNull();
            assertThatThrownBy(() -> DeletionVectorUtils.deserialize(BUCKET, "f1", malformed))
                    .isInstanceOf(DeletionVectorsMismatchException.class)
                    .hasMessageContaining("The deletion vector of data file f1 of bucket");
        }
    }
}
