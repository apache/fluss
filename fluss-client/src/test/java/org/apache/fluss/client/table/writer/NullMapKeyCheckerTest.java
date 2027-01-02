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

package org.apache.fluss.client.table.writer;

import org.apache.fluss.row.BinaryRow.BinaryRowFormat;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericMap;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalMap;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.serializer.RowSerializer;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Collections;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link NullMapKeyChecker}. */
class NullMapKeyCheckerTest {

    private static final DataType MAP = DataTypes.MAP(DataTypes.INT(), DataTypes.INT());
    private static final InternalMap VALID = map(1, 1);
    private static final InternalMap NULL_KEY = map(null, 1);

    @ParameterizedTest(name = "{0}")
    @MethodSource("columns")
    void testNullKeyAtAnyLevel(DataType type, Object valid, Object invalid) {
        RowType rowType =
                DataTypes.ROW(DataTypes.FIELD("id", DataTypes.INT()), DataTypes.FIELD("col", type));
        NullMapKeyChecker checker = new NullMapKeyChecker(rowType, null);

        assertThatCode(() -> checker.check(GenericRow.of(1, valid))).doesNotThrowAnyException();
        assertThatCode(() -> checker.check(GenericRow.of(1, null))).doesNotThrowAnyException();
        assertThatThrownBy(() -> checker.check(GenericRow.of(1, invalid)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "MAP keys cannot be null, but the value of column 'col' contains a null key.");
    }

    private static Stream<Arguments> columns() {
        return Stream.of(
                Arguments.of(MAP, VALID, NULL_KEY),
                // null and empty containers next to the map with the null key
                Arguments.of(
                        DataTypes.ARRAY(MAP),
                        GenericArray.of(null, GenericMap.of(), VALID),
                        GenericArray.of(null, GenericMap.of(), NULL_KEY)),
                Arguments.of(
                        DataTypes.ROW(DataTypes.INT(), MAP),
                        GenericRow.of(null, VALID),
                        GenericRow.of(null, NULL_KEY)),
                Arguments.of(DataTypes.MAP(DataTypes.INT(), MAP), map(1, VALID), map(1, NULL_KEY)),
                Arguments.of(
                        DataTypes.MAP(DataTypes.ROW(MAP), DataTypes.INT()),
                        map(GenericRow.of(VALID), 1),
                        map(GenericRow.of(NULL_KEY), 1)));
    }

    @Test
    void testNullValuesAreAccepted() {
        NullMapKeyChecker checker = new NullMapKeyChecker(DataTypes.ROW(MAP), null);

        assertThatCode(() -> checker.check(GenericRow.of(map(1, null)))).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @EnumSource(
            value = BinaryRowFormat.class,
            names = {"INDEXED", "COMPACTED"})
    void testRowThatIsAlreadyEncoded(BinaryRowFormat format) {
        NullMapKeyChecker checker = new NullMapKeyChecker(DataTypes.ROW(MAP), null);
        RowSerializer serializer = new RowSerializer(new DataType[] {MAP}, format);

        assertThatCode(() -> checker.check(serializer.toBinaryRow(GenericRow.of(VALID))))
                .doesNotThrowAnyException();
        InternalRow invalid = serializer.toBinaryRow(GenericRow.of(NULL_KEY));
        assertThatThrownBy(() -> checker.check(invalid))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testOnlyTargetColumnsAreChecked() {
        NullMapKeyChecker checker =
                new NullMapKeyChecker(DataTypes.ROW(DataTypes.INT(), MAP, MAP), new int[] {0, 2});

        assertThatCode(() -> checker.check(GenericRow.of(1, NULL_KEY, VALID)))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> checker.check(GenericRow.of(1, VALID, NULL_KEY)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'f2'");
    }

    private static InternalMap map(Object key, Object value) {
        return new GenericMap(Collections.singletonMap(key, value));
    }
}
