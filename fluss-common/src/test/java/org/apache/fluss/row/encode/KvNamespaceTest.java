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

package org.apache.fluss.row.encode;

import org.apache.fluss.exception.InvalidRequestException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Persisted namespace identities and physical DATA boundaries. */
class KvNamespaceTest {
    @Test
    void testPersistedNamespace() {
        assertThat(KvNamespace.DATA.id()).isZero();
        assertThat(KvNamespace.INDEX_PROGRESS.id()).isEqualTo((byte) 1);
        assertThat(KvNamespace.fromId((byte) 0)).isEqualTo(KvNamespace.DATA);
        assertThat(KvNamespace.fromId((byte) 1)).isEqualTo(KvNamespace.INDEX_PROGRESS);
        assertThatThrownBy(() -> KvNamespace.fromId((byte) 2))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testPhysicalDataBoundaries() {
        byte[] logical = {7};
        assertThat(KvKeyLayout.PLAIN.encode(KvNamespace.DATA, logical)).isSameAs(logical);
        assertThat(KvKeyLayout.PLAIN.decodeDataKey(logical)).isSameAs(logical);
        assertThat(KvKeyLayout.PLAIN.dataUpperBound()).isNull();
        assertThat(KvKeyLayout.PLAIN.dataPrefix()).isEmpty();
        assertThat(KvKeyLayout.PLAIN.dataKeyOffset(logical)).isZero();
        byte[] data = KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, logical);
        assertThat(data).containsExactly((byte) 0, (byte) 7);
        assertThat(KvKeyLayout.NAMESPACED.decodeDataKey(data)).containsExactly(logical);
        assertThat(KvKeyLayout.NAMESPACED.dataUpperBound()).containsExactly((byte) 1);
        assertThat(KvKeyLayout.NAMESPACED.dataPrefix()).containsExactly((byte) 0);
        assertThat(KvKeyLayout.NAMESPACED.dataKeyOffset(data)).isOne();
        assertThat(KvKeyLayout.NAMESPACED.encode(KvNamespace.INDEX_PROGRESS, logical))
                .containsExactly((byte) 1, (byte) 7);
        KvKeyLayout.NAMESPACED.validateDataKey(new byte[] {0});
        for (byte[] invalid : new byte[][] {new byte[0], new byte[] {1}, new byte[] {2}}) {
            assertThatThrownBy(() -> KvKeyLayout.NAMESPACED.decodeDataKey(invalid))
                    .isInstanceOf(InvalidRequestException.class);
            assertThatThrownBy(() -> KvKeyLayout.NAMESPACED.dataKeyOffset(invalid))
                    .isInstanceOf(InvalidRequestException.class);
        }
        assertThatThrownBy(() -> KvKeyLayout.PLAIN.encode(KvNamespace.INDEX_PROGRESS, logical))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testEncodeRejectsNullNamespace() {
        byte[] logicalKey = {7};
        ByteBuffer buffer = ByteBuffer.wrap(logicalKey);
        for (KvKeyLayout layout : KvKeyLayout.values()) {
            assertThatThrownBy(() -> layout.encode(null, logicalKey))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> layout.encode(null, buffer))
                    .isInstanceOf(NullPointerException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testEncodeByteBuffer(boolean readOnly) {
        ByteBuffer slice = ByteBuffer.wrap(new byte[] {8, 9, 7, 6, 5}, 1, 4).slice();
        ByteBuffer key = readOnly ? slice.asReadOnlyBuffer() : slice;
        key.position(1);
        key.limit(3);

        assertThat(KvKeyLayout.PLAIN.encode(KvNamespace.DATA, key))
                .containsExactly((byte) 7, (byte) 6);
        assertThat(key.position()).isEqualTo(1);
        assertThat(key.limit()).isEqualTo(3);
        assertThat(KvKeyLayout.NAMESPACED.encode(KvNamespace.DATA, key))
                .containsExactly(KvNamespace.DATA.id(), (byte) 7, (byte) 6);
        assertThat(key.position()).isEqualTo(1);
        assertThat(key.limit()).isEqualTo(3);
        assertThatThrownBy(() -> KvKeyLayout.PLAIN.encode(KvNamespace.INDEX_PROGRESS, key))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
