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

package org.apache.fluss.types.variant;

import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ShreddingSchema} and {@link ShreddedField}. */
class ShreddingSchemaTest {
    @Test
    void testImmutableCanonicalLayout() {
        ShreddedField a = new ShreddedField("a", DataTypes.BIGINT().copy(false));
        ShreddedField z = new ShreddedField("z", DataTypes.STRING());
        List<ShreddedField> input = new ArrayList<>(Arrays.asList(z, a));
        ShreddingSchema schema = new ShreddingSchema("v", input);
        input.clear();
        assertThat(schema.getVariantColumnName()).isEqualTo("v");
        assertThat(schema.getFields()).containsExactly(a, z);
        assertThat(a.getShreddedType()).isEqualTo(DataTypes.BIGINT());
        assertThatThrownBy(() -> schema.getFields().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(schema)
                .isEqualTo(new ShreddingSchema("v", Arrays.asList(a, z)))
                .hasSameHashCodeAs(new ShreddingSchema("v", Arrays.asList(z, a)));
        assertThat(schema.toString()).contains("v", "a", "BIGINT", "z", "STRING");
        assertThat(schema)
                .isNotEqualTo(new ShreddingSchema("other", Arrays.asList(a, z)))
                .isNotEqualTo(new ShreddingSchema("v", Collections.singletonList(a)))
                .isNotEqualTo(null)
                .isNotEqualTo("v")
                .isEqualTo(schema);
        assertThat(a)
                .isEqualTo(new ShreddedField("a", DataTypes.BIGINT()))
                .hasSameHashCodeAs(new ShreddedField("a", DataTypes.BIGINT()))
                .isNotEqualTo(new ShreddedField("a", DataTypes.STRING()))
                .isNotEqualTo(z)
                .isNotEqualTo(null)
                .isNotEqualTo("a")
                .isEqualTo(a);
    }

    @Test
    void testRejectsDuplicateNames() {
        assertThatThrownBy(
                        () ->
                                new ShreddingSchema(
                                        "v",
                                        Arrays.asList(
                                                new ShreddedField("a", DataTypes.BIGINT()),
                                                new ShreddedField("a", DataTypes.STRING()))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate");
    }

    @Test
    void testRejectsNullInputs() {
        assertThatThrownBy(() -> new ShreddedField(null, DataTypes.BIGINT()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ShreddedField("a", null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ShreddingSchema(null, Collections.emptyList()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ShreddingSchema("v", null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ShreddingSchema("v", Collections.singletonList(null)))
                .isInstanceOf(NullPointerException.class);
    }
}
