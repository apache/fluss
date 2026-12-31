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

package org.apache.fluss.server.coordinator;

import org.apache.fluss.exception.InvalidAlterTableException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaUpdateTest {

    @Test
    void testAddColumnToSequenceGroupAndOrdinaryColumn() {
        Schema initialSchema = schema();

        Schema updatedSchema =
                SchemaUpdate.applySchemaChanges(
                        initialSchema,
                        Arrays.asList(
                                TableChange.addColumnToSequenceGroup(
                                        "pay_method",
                                        DataTypes.STRING(),
                                        null,
                                        TableChange.ColumnPosition.last(),
                                        Collections.singletonList("pay_time")),
                                TableChange.addColumn(
                                        "note",
                                        DataTypes.STRING(),
                                        null,
                                        TableChange.ColumnPosition.last())));

        assertThat(updatedSchema.getColumnNames())
                .containsExactly("order_id", "pay_status", "pay_time", "pay_method", "note");
        assertThat(updatedSchema.getSequenceGroups())
                .singleElement()
                .satisfies(
                        group -> {
                            assertThat(group.getSequenceColumnNames()).containsExactly("pay_time");
                            assertThat(group.getProtectedColumnNames())
                                    .containsExactly("pay_status", "pay_method");
                            assertThat(group.isRemoveRecordOnDelete()).isTrue();
                        });
    }

    @Test
    void testAddingColumnToUnknownSequenceGroupFails() {
        assertThatThrownBy(
                        () ->
                                SchemaUpdate.applySchemaChanges(
                                        schema(),
                                        Collections.singletonList(
                                                TableChange.addColumnToSequenceGroup(
                                                        "pay_method",
                                                        DataTypes.STRING(),
                                                        null,
                                                        TableChange.ColumnPosition.last(),
                                                        Collections.singletonList(
                                                                "unknown_time")))))
                .isInstanceOf(InvalidAlterTableException.class)
                .hasMessageContaining("Sequence group")
                .hasMessageContaining("does not exist");
    }

    private static Schema schema() {
        return Schema.newBuilder()
                .column("order_id", DataTypes.BIGINT())
                .column("pay_status", DataTypes.STRING())
                .column("pay_time", DataTypes.BIGINT())
                .primaryKey("order_id")
                .sequenceGroup(
                        Schema.SequenceGroup.builder("payment")
                                .sequenceBy("pay_time")
                                .columns("pay_status")
                                .removeRecordOnDelete(true)
                                .build())
                .build();
    }
}
