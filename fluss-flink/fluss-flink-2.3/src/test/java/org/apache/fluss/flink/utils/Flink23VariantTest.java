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

import org.apache.flink.types.variant.BinaryVariantInternalBuilder;
import org.apache.flink.types.variant.Variant;
import org.apache.flink.types.variant.VariantBuilder;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;

/** Native Variant interoperability tests for Flink 2.3. */
public class Flink23VariantTest extends FlinkVariantTestBase {
    @Override
    protected Object parseNative(String json) throws Exception {
        return BinaryVariantInternalBuilder.parseJson(json, false);
    }

    @Override
    protected Object field(Object variant, String name) {
        return ((Variant) variant).getField(name);
    }

    @Override
    protected String nativeJson(Object variant) {
        return ((Variant) variant).toJson();
    }

    @Override
    protected List<Object> nativeScalars() {
        VariantBuilder builder = Variant.newBuilder();
        return Arrays.asList(
                builder.of((byte) 1),
                builder.of((short) 1),
                builder.of(1),
                builder.of(1L),
                builder.of(1.25f),
                builder.of(-0.0d),
                builder.of(Double.NaN),
                builder.of(new BigDecimal("0.0000000001")),
                builder.of(new byte[] {0, 1, -1}),
                builder.of(LocalDate.of(1970, 1, 2)),
                builder.of(Instant.ofEpochSecond(-1)),
                builder.of(LocalDateTime.of(2026, 1, 2, 3, 4, 5)));
    }
}
