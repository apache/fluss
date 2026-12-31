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

package org.apache.fluss.server.utils;

import org.junit.jupiter.api.Test;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link RoaringBitmapUtils}. */
class RoaringBitmapUtilsTest {

    @Test
    void testSerializePortableRoaringBitmap64() throws Exception {
        Roaring64NavigableMap bitmap = Roaring64NavigableMap.bitmapOf((1L << 32) + 2);
        byte[] lowBits = RoaringBitmapUtils.serializeRoaringBitmap32(RoaringBitmap.bitmapOf(2));
        ByteBuffer expected =
                ByteBuffer.allocate(12 + lowBits.length)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        // the number of 32-bit bitmaps
                        .putLong(1)
                        // the high bits of the first one
                        .putInt(1)
                        .put(lowBits);
        assertThat(RoaringBitmapUtils.serializePortableRoaringBitmap64(bitmap))
                .isEqualTo(expected.array());
    }
}
