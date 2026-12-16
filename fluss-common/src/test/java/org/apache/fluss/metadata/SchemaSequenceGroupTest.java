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

import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests schema constraints for sequence groups. */
class SchemaSequenceGroupTest {
    @Test
    void testProtectedColumnNullability() {
        assertInvalid(requiredValue(DataTypes.INT()), "'v'");
        assertThat(requiredValue(DataTypes.INT().copy(false)).build().getSequenceGroups())
                .hasSize(1);
    }

    private static Schema.Builder requiredValue(DataType ts) {
        return schema().column("ts", ts)
                .column("v", DataTypes.INT().copy(false))
                .sequenceGroup(asList("g", "ts"), singletonList("v"));
    }

    @Test
    void testInvalidSequenceGroupDeclarations() {
        assertThatThrownBy(() -> columns().sequenceGroup("g", "a").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("primary-key table");
        assertInvalid(schema().sequenceGroup("missing", "a"), "'missing'");
        assertInvalid(schema().sequenceGroup("g", "missing"), "'missing'");
        assertInvalid(schema().sequenceGroup("k", "a"), "primary key");
        assertInvalid(schema().sequenceGroup("g", "k"), "primary key");
        assertInvalid(schema().enableAutoIncrement("g").sequenceGroup("g", "a"), "auto increment");
        assertInvalid(schema().enableAutoIncrement("a").sequenceGroup("g", "a"), "auto increment");
    }

    @Test
    void testEmptyGroups() {
        assertThatThrownBy(() -> schema().sequenceGroup(emptyList(), singletonList("a")).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> schema().sequenceGroup("g").build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testDuplicateSequenceColumns() {
        assertThatThrownBy(() -> new Schema.SequenceGroup(asList("g", "g"), singletonList("a")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'g'");
    }

    @Test
    void testDuplicateProtectedColumns() {
        assertThatThrownBy(() -> new Schema.SequenceGroup(singletonList("g"), asList("a", "a")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'a'");
    }

    @Test
    void testOverlappingSequenceAndProtectedColumns() {
        assertThatThrownBy(() -> new Schema.SequenceGroup(singletonList("g"), singletonList("g")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'g'");
    }

    @Test
    void testExclusiveColumnAssignmentAcrossGroups() {
        assertInvalid(schema().sequenceGroup("g", "a").sequenceGroup("g", "b"), "'g'");
        assertInvalid(schema().sequenceGroup("g", "a").sequenceGroup("b", "a"), "'a'");
        assertInvalid(schema().sequenceGroup("g", "a").sequenceGroup("a", "b"), "'a'");
    }

    @Test
    void testUnsupportedSequenceColumnTypes() {
        for (DataType type : asList(DataTypes.ARRAY(DataTypes.INT()), DataTypes.VARIANT())) {
            assertInvalid(
                    schema().column("bad", type)
                            .sequenceGroup(asList("g", "bad"), singletonList("a")),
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
