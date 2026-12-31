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

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.InvalidRequestException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.BinaryRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.ByteArraySlice;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for KV value layouts. */
class KvValueLayoutTest {

    @Test
    void testLayoutVersionMapping() {
        assertThat(KvValueLayout.fromVersion(1)).isSameAs(KvValueLayout.PLAIN);
        assertThat(KvValueLayout.fromVersion(2)).isSameAs(KvValueLayout.TAGGED);
        assertThatThrownBy(() -> KvValueLayout.fromVersion(3))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported KV value layout version 3");
    }

    @Test
    void testLongTagKeepsRpcValueBodyAsSuffix() {
        BinaryRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        byte[] value =
                ValueEncoder.forLayout(KvValueLayout.TAGGED, ignored -> 123L)
                        .encodeValue(new BinaryValue(DEFAULT_SCHEMA_ID, row));

        assertThat(KvValueLayout.TAGGED.valueBodyOffset()).isEqualTo(8);
        assertThat(KvValueLayout.TAGGED.schemaIdOffset()).isEqualTo(8);
        assertThat(KvValueLayout.TAGGED.rowPayloadOffset()).isEqualTo(10);
        assertThat(KvValueLayout.TAGGED.readValueTag(MemorySegment.wrap(value))).isEqualTo(123L);
        assertThat(KvValueLayout.TAGGED.readSchemaId(MemorySegment.wrap(value)))
                .isEqualTo(DEFAULT_SCHEMA_ID);

        ByteArraySlice rpcValue = KvValueLayout.TAGGED.toValueBodySlice(value);
        assertThat(rpcValue.array()).isSameAs(value);
        assertThat(rpcValue.offset()).isEqualTo(Long.BYTES);
        assertThat(rpcValue.length()).isEqualTo(value.length - Long.BYTES);
        assertThat(rpcValue.toByteArray())
                .containsExactly(ValueEncoder.encodeValue(DEFAULT_SCHEMA_ID, row));
        assertThat(KvValueLayout.TAGGED.toValueBodySlice(null)).isNull();
    }

    @Test
    void testEncodeValueWithCallerProvidedTag() {
        BinaryRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        byte[] value =
                ValueEncoder.forLayout(KvValueLayout.TAGGED)
                        .encodeValue(new BinaryValue(DEFAULT_SCHEMA_ID, row), 42L);

        assertThat(KvValueLayout.TAGGED.readValueTag(MemorySegment.wrap(value))).isEqualTo(42L);
        assertThatThrownBy(
                        () ->
                                ValueEncoder.forLayout(KvValueLayout.TAGGED)
                                        .encodeValue(new BinaryValue(DEFAULT_SCHEMA_ID, row)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("explicit value tag");
    }

    @Test
    void testTwoArgumentValueDecoderUsesPlainLayout() {
        BinaryRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        byte[] value = ValueEncoder.encodeValue(DEFAULT_SCHEMA_ID, row);
        TestingSchemaGetter schemaGetter = new TestingSchemaGetter(DEFAULT_SCHEMA_ID, DATA1_SCHEMA);

        BinaryValue implicitPlain =
                new ValueDecoder(schemaGetter, KvFormat.COMPACTED).decodeValue(value);
        BinaryValue explicitPlain =
                new ValueDecoder(schemaGetter, KvFormat.COMPACTED, KvValueLayout.PLAIN)
                        .decodeValue(value);

        assertThat(implicitPlain).isEqualTo(explicitPlain);
    }

    @Test
    void testPersistedHeaderByteOrder() {
        byte[] plainValue = new byte[KvValueLayout.PLAIN.rowPayloadOffset()];
        KvValueLayout.PLAIN.writeSchemaId(plainValue, (short) 0x1234);
        assertThat(plainValue).containsExactly((byte) 0x34, (byte) 0x12);

        byte[] taggedValue = new byte[KvValueLayout.TAGGED.rowPayloadOffset()];
        KvValueLayout.TAGGED.writeValueTag(taggedValue, 0x0102030405060708L);
        KvValueLayout.TAGGED.writeSchemaId(taggedValue, (short) 0x1234);
        assertThat(taggedValue)
                .containsExactly(
                        (byte) 0x01,
                        (byte) 0x02,
                        (byte) 0x03,
                        (byte) 0x04,
                        (byte) 0x05,
                        (byte) 0x06,
                        (byte) 0x07,
                        (byte) 0x08,
                        (byte) 0x34,
                        (byte) 0x12);
    }

    @ParameterizedTest
    @CsvSource({
        "false, COMPACTED, false, primary key",
        "true, INDEXED, false, COMPACTED",
        "true, COMPACTED, true, lake"
    })
    void testKeyExcludedTableRequirements(
            boolean primaryKey, KvFormat format, boolean lake, String message) {
        TableDescriptor.Builder descriptor =
                TableDescriptor.builder()
                        .schema(primaryKey ? DATA1_SCHEMA_PK : DATA1_SCHEMA)
                        .distributedBy(1)
                        .property(ConfigOptions.TABLE_KV_FORMAT, format);
        if (lake) {
            descriptor.property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.PAIMON);
        }
        TableInfo info =
                TableInfo.of(
                        TablePath.of("db", "table"),
                        1L,
                        1,
                        descriptor.build(),
                        "/tmp/fluss",
                        0L,
                        0L);
        assertThatThrownBy(
                        () ->
                                KeyExcludedValueCodec.create(
                                        info, new TestingSchemaGetter(1, info.getSchema())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testInterleavedFieldsAndReversedPhysicalKey(boolean tagged) {
        Schema schema =
                Schema.newBuilder()
                        .column("dt", DataTypes.INT())
                        .column("id", DataTypes.INT().copy(false))
                        .column("amount", DataTypes.INT())
                        .column("region", DataTypes.INT().copy(false))
                        .primaryKey("dt", "region", "id")
                        .build();
        TableDescriptor descriptor =
                TableDescriptor.builder()
                        .schema(schema)
                        .distributedBy(1, "region")
                        .partitionedBy("dt")
                        .build();
        TableInfo tableInfo =
                TableInfo.of(TablePath.of("db", "table"), 1L, 1, descriptor, "/tmp/fluss", 0L, 0L);
        // Partition column dt is absent from the physical key and must remain in the value.
        List<String> physicalKeys = tableInfo.getPhysicalPrimaryKeys();
        assertThat(physicalKeys).containsExactly("region", "id");
        BinaryRow row = compactedRow(schema.getRowType(), new Object[] {12, 7, 9, 3});
        KvValueLayout layout = tagged ? KvValueLayout.TAGGED : KvValueLayout.PLAIN;
        KeyExcludedValueCodec codec =
                new KeyExcludedValueCodec(
                        new TestingSchemaGetter(0x1234, schema), layout, physicalKeys);
        KeyExcludedValueCodec.Encoder encoder =
                codec.newEncoder(tagged ? fullRow -> fullRow.getInt(3) : null);
        byte[] bytes = encoder.encode(new BinaryValue((short) 0x1234, row));
        // Two nullable INT fields: one null-bit byte followed by their compacted values.
        byte[] body = new byte[] {0x34, 0x12, 0, 12, 9};
        byte[] expected = tagged ? new byte[] {0, 0, 0, 0, 0, 0, 0, 3, 0x34, 0x12, 0, 12, 9} : body;
        assertThat(bytes).isEqualTo(expected);
        CompactedKeyEncoder keyEncoder =
                CompactedKeyEncoder.createKeyEncoder(schema.getRowType(), physicalKeys);
        byte[] key = keyEncoder.encodeKey(row);
        KeyExcludedValueCodec.Decoder decoder = codec.newDecoder();
        BinaryValue borrowed = decoder.decode(key, bytes);
        BinaryValue restored = new BinaryValue(borrowed.schemaId, borrowed.row.copy());
        assertThat(restored).isEqualTo(new BinaryValue((short) 0x1234, row));
        BinaryRow next = compactedRow(schema.getRowType(), new Object[] {5, 4, null, 8});
        assertThat(
                        decoder.decode(
                                        keyEncoder.encodeKey(next),
                                        encoder.encode(new BinaryValue((short) 0x1234, next)))
                                .row)
                .isEqualTo(next);
        assertThat(restored.row).isEqualTo(row);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAllKeyWithEmptyValuePayload(boolean tagged) {
        Schema schema = Schema.newBuilder().column("id", DataTypes.INT()).primaryKey("id").build();
        BinaryRow row = compactedRow(schema.getRowType(), new Object[] {7});
        List<String> keys = Collections.singletonList("id");
        KvValueLayout layout = tagged ? KvValueLayout.TAGGED : KvValueLayout.PLAIN;
        KeyExcludedValueCodec codec =
                new KeyExcludedValueCodec(new TestingSchemaGetter(1, schema), layout, keys);
        byte[] bytes =
                codec.newEncoder(tagged ? ignored -> 42L : null)
                        .encode(new BinaryValue((short) 1, row));
        assertThat(bytes)
                .containsExactly(
                        tagged ? new byte[] {0, 0, 0, 0, 0, 0, 0, 42, 1, 0} : new byte[] {1, 0});
        byte[] key = CompactedKeyEncoder.createKeyEncoder(schema.getRowType(), keys).encodeKey(row);
        assertThat(codec.newDecoder().decode(key, bytes).row).isEqualTo(row);
        assertThatThrownBy(
                        () ->
                                codec.newDecoder()
                                        .decode(key, Arrays.copyOf(bytes, bytes.length + 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Expected empty value payload");
        assertThat(ValueEncoder.encodeValue((short) 1, row)).containsExactly(1, 0, 0, 7);
    }

    @Test
    void testStoredSchemaIdSelectsProjection() {
        Schema newSchema =
                Schema.newBuilder()
                        .fromSchema(DATA1_SCHEMA_PK)
                        .column("appended", DataTypes.INT())
                        .build();
        TestingSchemaGetter schemas = new TestingSchemaGetter(1, DATA1_SCHEMA_PK);
        schemas.updateLatestSchemaInfo(new SchemaInfo(newSchema, 2));
        List<String> keys = DATA1_SCHEMA_PK.getPrimaryKeyColumnNames();
        KeyExcludedValueCodec.Decoder decoder =
                new KeyExcludedValueCodec(schemas, KvValueLayout.PLAIN, keys).newDecoder();
        for (short id : new short[] {1, 2, 1}) {
            Schema schema = id == 1 ? DATA1_SCHEMA_PK : newSchema;
            BinaryRow row =
                    compactedRow(
                            schema.getRowType(),
                            id == 1 ? new Object[] {7, "v"} : new Object[] {7, "v", 11});
            byte[] bytes =
                    id == 1 ? new byte[] {1, 0, 0, 1, 118} : new byte[] {2, 0, 0, 1, 118, 11};
            byte[] key =
                    CompactedKeyEncoder.createKeyEncoder(schema.getRowType(), keys).encodeKey(row);
            assertThat(decoder.decode(key, bytes)).isEqualTo(new BinaryValue(id, row));
        }
    }

    @Test
    void testNamespacedNullableKeysAcrossSchemas() {
        Schema first =
                Schema.newBuilder()
                        .column("part", DataTypes.STRING())
                        .column("id", DataTypes.INT().copy(false))
                        .build();
        Schema second =
                Schema.newBuilder().fromSchema(first).column("amount", DataTypes.INT()).build();
        TestingSchemaGetter schemas = new TestingSchemaGetter(1, first);
        schemas.updateLatestSchemaInfo(new SchemaInfo(second, 2));
        KeyExcludedValueCodec.Decoder decoder =
                new KeyExcludedValueCodec(
                                schemas,
                                KvValueLayout.PLAIN,
                                Arrays.asList("id", "part"),
                                KvKeyLayout.NAMESPACED)
                        .newDecoder();
        byte[] allKeyValue = {1, 0};
        assertThat(decoder.decode(new byte[] {0x00, 7, 0}, allKeyValue))
                .isEqualTo(
                        new BinaryValue(
                                (short) 1,
                                compactedRow(first.getRowType(), new Object[] {null, 7})));
        assertThat(decoder.decode(new byte[] {0x00, 7, 1, 0}, new byte[] {2, 0, 0, 42}))
                .isEqualTo(
                        new BinaryValue(
                                (short) 2,
                                compactedRow(second.getRowType(), new Object[] {"", 7, 42})));
        assertThat(decoder.decode(new byte[] {0x00, 7, 1, 1, 'x'}, allKeyValue))
                .isEqualTo(
                        new BinaryValue(
                                (short) 1,
                                compactedRow(first.getRowType(), new Object[] {"x", 7})));
        assertThatThrownBy(() -> decoder.decode(new byte[] {1, 7, 0}, allKeyValue))
                .isInstanceOf(InvalidRequestException.class);
    }
}
