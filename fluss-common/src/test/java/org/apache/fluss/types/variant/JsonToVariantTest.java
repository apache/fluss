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

import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.node.JsonNodeFactory;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests direct encoding of Jackson trees into Parquet Variant values. */
class JsonToVariantTest {
    private static final ObjectMapper MAPPER =
            new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

    @ParameterizedTest
    @ValueSource(
            strings = {
                "null",
                "true",
                "false",
                "\"line\\n雪\"",
                "[]",
                "{}",
                "{\"z\":[{\"雪\":1,\"a\":true},null,[]],\"a\":{\"z\":\"😀\",\"雪\":{}}}",
                "[-128,127,128,-32768,32768,2147483648,-9223372036854775808,9223372036854775807]",
                "9223372036854775808",
                "123456789012345678901234567890123456789",
                "12345678901234567890.123456789012345678",
                "12345678901234567890.1234567890123456789",
                "0.00000000000000000000000000000000000001",
                "1e-39",
                "1e2",
                "1e40"
            })
    void testMatchesJsonEncoding(String json) throws Exception {
        assertThat(JsonToVariant.fromJsonNode(MAPPER.readTree(json)))
                .isEqualTo(Variant.fromJson(json));
    }

    @Test
    void testFloatingPointNodesRetainTheirBinaryValues() {
        assertThat(JsonToVariant.fromJsonNode(NODES.numberNode(0.1f)))
                .isEqualTo(Variant.ofDouble(0.1f));
        assertThat(JsonToVariant.fromJsonNode(NODES.numberNode(-0.0d)))
                .isEqualTo(Variant.ofDouble(-0.0d));
    }

    @Test
    void testRejectsNumbersOutsideDoubleRange() {
        for (JsonNode number :
                Arrays.asList(
                        NODES.numberNode(BigInteger.TEN.pow(400)),
                        NODES.numberNode(new BigDecimal("1e400")),
                        NODES.numberNode(Double.NEGATIVE_INFINITY),
                        NODES.numberNode(Float.NaN))) {
            assertThatThrownBy(() -> JsonToVariant.fromJsonNode(number))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("JSON number is outside the Variant numeric range.");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"?\":1,\"\\uD800\":2}", "[{\"x\":\"\\uDC00\"}]"})
    void testRejectsUnpairedSurrogates(String json) throws Exception {
        JsonNode root = MAPPER.readTree(json);
        assertThatThrownBy(() -> JsonToVariant.fromJsonNode(root))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unpaired surrogate");
    }

    @Test
    void testRejectsNonJsonNodes() {
        for (JsonNode node :
                Arrays.asList(
                        null,
                        NODES.missingNode(),
                        NODES.binaryNode(new byte[] {1}),
                        NODES.pojoNode("value"),
                        NODES.arrayNode().add(NODES.missingNode()))) {
            assertThatThrownBy(() -> JsonToVariant.fromJsonNode(node))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void testRejectsOversizedContainer() {
        String element = new String(new char[64 * 1024]);
        ArrayNode array = NODES.arrayNode();
        for (int i = 0; i < Variant.MAX_COMPONENT_SIZE / element.length(); i++) {
            array.add(element);
        }
        assertThatThrownBy(() -> JsonToVariant.fromJsonNode(array))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("16 MiB");
    }
}
