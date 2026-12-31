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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonFactory;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonToken;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.ByteArraySlice;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Parses strict JSON into the Parquet Variant binary representation. */
@Internal
public final class JsonToVariant {

    private static final JsonFactory JSON_FACTORY =
            new JsonFactory().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

    private final byte[] metadata;
    private final Map<String, Integer> ids = new HashMap<>();

    private JsonToVariant(FieldNames fieldNames) {
        List<String> dictionary = new ArrayList<>(fieldNames.sortedNames);
        metadata = VariantUtil.buildMetadata(dictionary);
        for (int i = 0; i < dictionary.size(); i++) {
            ids.put(dictionary.get(i), i);
        }
    }

    /**
     * Encodes a JSON tree directly, sharing one sorted field-name dictionary across all objects.
     *
     * @throws IllegalArgumentException if a node is not a JSON value or exceeds Variant limits
     */
    public static Variant fromJsonNode(JsonNode root) {
        checkArgument(root != null && !root.isMissingNode(), "Expected a JSON value.");
        FieldNames names = new FieldNames();
        names.collect(root);
        JsonToVariant encoder = new JsonToVariant(names);
        return new Variant(encoder.metadata, encoder.encodeValue(root));
    }

    /**
     * Parses one JSON value, pre-registering names so nested values share stable dictionary IDs.
     */
    static Variant parse(String json) {
        FieldNames names = new FieldNames();
        try {
            try (JsonParser parser = JSON_FACTORY.createParser(json)) {
                int depth = 0;
                boolean hasRoot = false;
                JsonToken token;
                while ((token = parser.nextToken()) != null) {
                    if (depth == 0 && !token.isStructEnd()) {
                        checkArgument(!hasRoot, "Expected exactly one JSON value.");
                        hasRoot = true;
                    }
                    if (token.isStructStart()) {
                        depth++;
                    } else if (token.isStructEnd()) {
                        depth--;
                    } else if (token == JsonToken.FIELD_NAME) {
                        names.add(parser.currentName());
                    }
                }
                checkArgument(hasRoot, "Expected a JSON value.");
            }
            JsonToVariant encoder = new JsonToVariant(names);
            try (JsonParser parser = JSON_FACTORY.createParser(json)) {
                parser.nextToken();
                return new Variant(encoder.metadata, encoder.parseValue(parser));
            }
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid JSON value", e);
        }
    }

    private byte[] encodeValue(JsonNode node) {
        if (node.isObject()) {
            List<Integer> fieldIds = new ArrayList<>(node.size());
            List<ByteArraySlice> fields = new ArrayList<>(node.size());
            int fieldBytes = 0;
            Iterator<Map.Entry<String, JsonNode>> entries = node.fields();
            while (entries.hasNext()) {
                Map.Entry<String, JsonNode> entry = entries.next();
                fieldIds.add(ids.get(entry.getKey()));
                fieldBytes = addField(fields, fieldBytes, encodeValue(entry.getValue()));
            }
            return VariantUtil.encodeObject(metadata, fieldIds, fields);
        } else if (node.isArray()) {
            List<byte[]> elements = new ArrayList<>(node.size());
            int elementBytes = 0;
            for (JsonNode element : node) {
                elementBytes = addElement(elements, elementBytes, encodeValue(element));
            }
            return VariantUtil.encodeArray(elements);
        } else if (node.isTextual()) {
            return VariantUtil.encodeString(VariantUtil.encodeUtf8(node.textValue()));
        } else if (node.isNull()) {
            return VariantUtil.encodeNull();
        } else if (node.isBoolean()) {
            return VariantUtil.encodeBoolean(node.booleanValue());
        } else if (node.isNumber()) {
            if (node.isIntegralNumber()) {
                return node.canConvertToLong()
                        ? encodeInteger(node.longValue())
                        : encodeDecimalOrDouble(new BigDecimal(node.bigIntegerValue()));
            }
            return node.isBigDecimal()
                    ? encodeDecimalOrDouble(node.decimalValue())
                    : encodeFiniteDouble(node.doubleValue());
        }
        throw new IllegalArgumentException("Unsupported JSON node type: " + node.getNodeType());
    }

    private byte[] parseValue(JsonParser parser) throws IOException {
        switch (parser.currentToken()) {
            case START_OBJECT:
                List<Integer> fieldIds = new ArrayList<>();
                List<ByteArraySlice> fields = new ArrayList<>();
                int fieldBytes = 0;
                while (parser.nextToken() != JsonToken.END_OBJECT) {
                    fieldIds.add(ids.get(parser.currentName()));
                    parser.nextToken();
                    fieldBytes = addField(fields, fieldBytes, parseValue(parser));
                }
                return VariantUtil.encodeObject(metadata, fieldIds, fields);
            case START_ARRAY:
                List<byte[]> elements = new ArrayList<>();
                int elementBytes = 0;
                while (parser.nextToken() != JsonToken.END_ARRAY) {
                    elementBytes = addElement(elements, elementBytes, parseValue(parser));
                }
                return VariantUtil.encodeArray(elements);
            case VALUE_STRING:
                return VariantUtil.encodeString(VariantUtil.encodeUtf8(parser.getText()));
            case VALUE_NULL:
                return VariantUtil.encodeNull();
            case VALUE_TRUE:
            case VALUE_FALSE:
                return VariantUtil.encodeBoolean(parser.getBooleanValue());
            case VALUE_NUMBER_INT:
            case VALUE_NUMBER_FLOAT:
                return encodeNumber(parser.getText());
            default:
                throw new IllegalArgumentException(
                        "Unexpected JSON token: " + parser.currentToken());
        }
    }

    private static int addField(List<ByteArraySlice> fields, int fieldBytes, byte[] value) {
        fields.add(ByteArraySlice.wrap(value));
        int size = VariantUtil.checkComponentSize((long) fieldBytes + value.length);
        VariantUtil.checkComponentSize(3L + 2L * fields.size() + size);
        return size;
    }

    private static int addElement(List<byte[]> elements, int elementBytes, byte[] value) {
        elements.add(value);
        int size = VariantUtil.checkComponentSize((long) elementBytes + value.length);
        VariantUtil.checkComponentSize(3L + elements.size() + size);
        return size;
    }

    private static byte[] encodeNumber(String text) {
        if (text.indexOf('e') < 0 && text.indexOf('E') < 0) {
            if (text.indexOf('.') < 0) {
                try {
                    return encodeInteger(Long.parseLong(text));
                } catch (NumberFormatException ignored) {
                    // Larger JSON integers can still be represented exactly as Variant decimals.
                }
            }
            BigDecimal decimal = new BigDecimal(text);
            if (fitsDecimal(decimal)) {
                return VariantUtil.encodeDecimal(decimal);
            }
        }
        return encodeFiniteDouble(Double.parseDouble(text));
    }

    private static byte[] encodeInteger(long value) {
        if (value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE) {
            return VariantUtil.encodeByte((byte) value);
        } else if (value >= Short.MIN_VALUE && value <= Short.MAX_VALUE) {
            return VariantUtil.encodeShort((short) value);
        } else if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
            return VariantUtil.encodeInt((int) value);
        }
        return VariantUtil.encodeLong(value);
    }

    private static byte[] encodeDecimalOrDouble(BigDecimal decimal) {
        return fitsDecimal(decimal)
                ? VariantUtil.encodeDecimal(decimal)
                : encodeFiniteDouble(decimal.doubleValue());
    }

    private static boolean fitsDecimal(BigDecimal decimal) {
        // A negative scale would require expanding the exponent to store a Variant decimal.
        return decimal.scale() >= 0 && decimal.precision() <= 38 && decimal.scale() <= 38;
    }

    private static byte[] encodeFiniteDouble(double value) {
        checkArgument(Double.isFinite(value), "JSON number is outside the Variant numeric range.");
        return VariantUtil.encodeDouble(value);
    }

    private static final class FieldNames {
        private final Set<String> sortedNames = new TreeSet<>(VariantUtil::compareFieldNames);
        private int nameBytes;

        private void collect(JsonNode node) {
            if (node.isObject()) {
                Iterator<Map.Entry<String, JsonNode>> entries = node.fields();
                while (entries.hasNext()) {
                    Map.Entry<String, JsonNode> entry = entries.next();
                    add(entry.getKey());
                    collect(entry.getValue());
                }
            } else if (node.isArray()) {
                for (JsonNode element : node) {
                    collect(element);
                }
            }
        }

        private void add(String name) {
            byte[] encodedName = VariantUtil.encodeUtf8(name);
            if (sortedNames.add(name)) {
                nameBytes = VariantUtil.checkComponentSize((long) nameBytes + encodedName.length);
                VariantUtil.checkComponentSize(3L + sortedNames.size() + nameBytes);
            }
        }
    }
}
