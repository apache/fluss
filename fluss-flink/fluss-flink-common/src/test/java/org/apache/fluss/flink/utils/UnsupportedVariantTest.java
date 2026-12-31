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

package org.apache.fluss.flink.utils;

import org.apache.fluss.flink.adapter.VariantAdapter;
import org.apache.fluss.testutils.common.MultiVersionTest;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies the error from connectors without a native Variant type. */
@MultiVersionTest
public class UnsupportedVariantTest {
    @Test
    void testRejectVariantAndNestedVariant() {
        assertThatThrownBy(() -> FlinkConversions.toFlinkType(DataTypes.VARIANT()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Flink 2.2 or 2.3");
        assertThatThrownBy(() -> FlinkConversions.toFlinkType(DataTypes.ARRAY(DataTypes.VARIANT())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Flink 2.2 or 2.3");
        assertThatThrownBy(() -> VariantAdapter.toFluss(new Object()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Flink 2.2 or 2.3");
    }
}
