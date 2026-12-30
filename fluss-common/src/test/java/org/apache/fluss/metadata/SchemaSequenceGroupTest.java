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

package org.apache.fluss.metadata;

import org.apache.fluss.metadata.Schema.SequenceGroup;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.utils.SchemaUtil;

import org.junit.jupiter.api.Test;

import java.util.List;

import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests schema constraints for sequence groups. */
class SchemaSequenceGroupTest {
    @Test
    void testWholeRow() {
        SequenceGroup whole = SequenceGroup.builder("row").sequenceBy("g").allColumns().build();
        Schema table =
                schema().column("serial", DataTypes.BIGINT())
                        .enableAutoIncrement("serial")
                        .sequenceGroup(whole)
                        .build();
        assertThat(whole.getProtectedColumnNames()).isEmpty();
        assertThat(SchemaUtil.resolveProtectedColumnNames(table, whole)).containsExactly("a", "b");
        assertInvalid(
                schema().column("required", DataTypes.INT().copy(false)).sequenceGroup(whole),
                "must be nullable");
    }

    @Test
    void testWholeRowMustBeOnlyGroup() {
        SequenceGroup whole = SequenceGroup.builder("row").sequenceBy("g").allColumns().build();
        SequenceGroup explicit = group("other", "a", "b");
        SequenceGroup another =
                SequenceGroup.builder("second").sequenceBy("a").allColumns().build();
        assertInvalid(schema().sequenceGroup(explicit).sequenceGroup(whole), "whole-row");
        assertInvalid(schema().sequenceGroup(whole).sequenceGroup(explicit), "whole-row");
        assertInvalid(schema().sequenceGroup(whole).sequenceGroup(another), "whole-row");
    }

    @Test
    void testProtectionModeSelection() {
        assertThat(group("row", "g", "*").isAllColumns()).isFalse();
        assertThatThrownBy(() -> SequenceGroup.builder("row").columns().allColumns())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot combine");
        assertThatThrownBy(() -> SequenceGroup.builder("row").allColumns().columns("a"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot combine");
        assertThatThrownBy(() -> SequenceGroup.builder("row").sequenceBy("g").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Protected columns must not be empty.");
        assertThatThrownBy(() -> SequenceGroup.builder("row").sequenceBy("g").columns().build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Protected columns must not be empty.");
    }

    @Test
    void testProtectedColumnNullability() {
        assertInvalid(requiredValue(DataTypes.INT()), "group 'payment'");
        assertThat(requiredValue(DataTypes.INT().copy(false)).build().getSequenceGroups())
                .hasSize(1);
    }

    private static Schema.Builder requiredValue(DataType ts) {
        return schema().column("ts", ts)
                .column("v", DataTypes.INT().copy(false))
                .sequenceGroup(
                        SequenceGroup.builder("payment")
                                .sequenceBy("g", "ts")
                                .columns("v")
                                .build());
    }

    private static SequenceGroup group(String name, String sequence, String column) {
        return SequenceGroup.builder(name).sequenceBy(sequence).columns(column).build();
    }

    @Test
    void testGroupNames() {
        assertThatThrownBy(() -> SequenceGroup.builder(null))
                .isInstanceOf(NullPointerException.class);
        for (String name : asList("", "_g", "g__1", "g.1", "g-1", "g 1")) {
            assertThatThrownBy(() -> group(name, "g", "a"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Invalid sequence group name");
        }
        assertInvalid(
                schema().column("ts", DataTypes.INT())
                        .sequenceGroup(group("g_1", "g", "a"))
                        .sequenceGroup(group("g_1", "ts", "b")),
                "Duplicate sequence group name 'g_1'.");
    }

    @Test
    void testGroupValueSemantics() {
        List<String> sequence = asList("g");
        String[] columns = {"a"};
        SequenceGroup.Builder builder =
                SequenceGroup.builder("G_1").sequenceBy(sequence).columns(columns);
        sequence.set(0, "changed");
        columns[0] = "changed";
        SequenceGroup group = builder.build();
        assertThat(group)
                .isEqualTo(group("G_1", "g", "a"))
                .hasSameHashCodeAs(group("G_1", "g", "a"))
                .isNotEqualTo(group("G_2", "g", "a"));
        assertThat(group.toString()).contains("G_1");
        assertThatThrownBy(() -> group.getSequenceColumnNames().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> group.getProtectedColumnNames().clear())
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testInvalidSequenceGroupDeclarations() {
        SequenceGroup valid = group("first", "g", "a");
        assertThatThrownBy(() -> columns().sequenceGroup(valid).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("primary-key table");
        assertInvalid(schema().sequenceGroup(group("first", "missing", "a")), "'missing'");
        assertInvalid(schema().sequenceGroup(group("first", "g", "missing")), "'missing'");
        assertInvalid(schema().sequenceGroup(group("first", "k", "a")), "primary key");
        assertInvalid(schema().sequenceGroup(group("first", "g", "k")), "primary key");
        assertInvalid(schema().enableAutoIncrement("g").sequenceGroup(valid), "auto increment");
        assertInvalid(schema().enableAutoIncrement("a").sequenceGroup(valid), "auto increment");
    }

    @Test
    void testEmptyGroups() {
        assertThatThrownBy(() -> SequenceGroup.builder("first").columns("a").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SequenceGroup.builder("first").sequenceBy("g").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> group("first", null, "a"))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> group("first", "g", null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void testDuplicateSequenceColumns() {
        assertThatThrownBy(
                        () ->
                                SequenceGroup.builder("first")
                                        .sequenceBy("g", "g")
                                        .columns("a")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'g'");
    }

    @Test
    void testDuplicateProtectedColumns() {
        assertThatThrownBy(
                        () ->
                                SequenceGroup.builder("first")
                                        .sequenceBy("g")
                                        .columns("a", "a")
                                        .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'a'");
    }

    @Test
    void testOverlappingSequenceAndProtectedColumns() {
        assertThatThrownBy(() -> group("first", "g", "g"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'g'");
    }

    @Test
    void testExclusiveColumnAssignmentAcrossGroups() {
        SequenceGroup first = group("first", "g", "a");
        assertInvalid(
                schema().sequenceGroup(first).sequenceGroup(group("second", "g", "b")), "'g'");
        assertInvalid(
                schema().sequenceGroup(first).sequenceGroup(group("second", "b", "a")), "'a'");
        assertInvalid(
                schema().sequenceGroup(first).sequenceGroup(group("second", "a", "b")), "'a'");
    }

    @Test
    void testUnsupportedSequenceColumnTypes() {
        for (DataType type : asList(DataTypes.ARRAY(DataTypes.INT()), DataTypes.VARIANT())) {
            assertInvalid(
                    schema().column("bad", type)
                            .sequenceGroup(
                                    SequenceGroup.builder("first")
                                            .sequenceBy("g", "bad")
                                            .columns("a")
                                            .build()),
                    "'bad'");
        }
    }

    private static Schema.Builder columns() {
        return Schema.newBuilder()
                .column("k", DataTypes.INT())
                .column("g", DataTypes.INT())
                .column("a", DataTypes.INT())
                .column("b", DataTypes.INT());
    }

    private static Schema.Builder schema() {
        return columns().primaryKey("k");
    }

    private static void assertInvalid(Schema.Builder builder, String message) {
        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message);
    }
}
