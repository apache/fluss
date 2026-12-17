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

package org.apache.fluss.lake.deletionvectors;

import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link FilePos}. */
class FilePosTest {

    @Test
    void testEncoding() throws IOException {
        assertThat(new FilePos(0, 5L).encode()).containsExactly(0x00, 0x05);
        // 300 is 0b10_0101100: the low 7 bits with the continuation bit, then 0b10
        assertThat(new FilePos(1, 300L).encode()).containsExactly(0x01, 0xac, 0x02);
        // file ids are 64-bit like positions: the largest of each takes 9 bytes
        assertThat(new FilePos(Long.MAX_VALUE, Long.MAX_VALUE).encode()).hasSize(18);
    }

    @Test
    void testRoundTrip() throws IOException {
        // the smallest and largest values of each varint length up to 3 bytes, the first file id
        // above the int range, and the largest file id
        long[] values = {0, 127, 128, 16383, 16384, Integer.MAX_VALUE + 1L, Long.MAX_VALUE};
        int[] sizes = {1, 1, 2, 2, 3, 5, 9};
        for (int i = 0; i < values.length; i++) {
            FilePos pos = new FilePos(values[i], values[i]);
            byte[] encoded = pos.encode();
            assertThat(encoded).hasSize(2 * sizes[i]);
            assertThat(FilePos.decode(encoded)).isEqualTo(pos);
        }
    }

    @Test
    void testDecodeWithOffset() throws IOException {
        FilePos pos = new FilePos(1L << 40, 9999L);
        byte[] encoded = pos.encode();

        byte[] padded = new byte[10 + encoded.length];
        System.arraycopy(encoded, 0, padded, 10, encoded.length);

        FilePos decoded = FilePos.decode(padded, 10);
        assertThat(decoded).isEqualTo(pos);
    }

    @Test
    void testEqualsAndHashCode() {
        FilePos a = new FilePos(1, 100L);
        FilePos b = new FilePos(1, 100L);
        FilePos c = new FilePos(2, 100L);
        FilePos d = new FilePos(1, 200L);

        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
        assertThat(a).isNotEqualTo(c);
        assertThat(a).isNotEqualTo(d);
    }

    @Test
    void testToString() {
        FilePos pos = new FilePos(5, 42L);
        assertThat(pos.toString()).contains("fileId=5").contains("rowPosition=42");
    }
}
