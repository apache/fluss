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

package org.apache.fluss.flink.sink.serializer;

import org.apache.fluss.flink.row.OperationType;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.types.IntType;
import org.apache.fluss.types.RowType;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link RowDataSerializationSchema}. */
class RowDataSerializationSchemaTest {

    @ParameterizedTest
    @CsvSource({
        "false,false,false,UPSERT,DELETE",
        "false,false,true,UPSERT,IGNORE",
        "false,true,false,UPSERT,RETRACT",
        "false,true,true,UPSERT,IGNORE",
        "true,false,false,APPEND,APPEND",
        "true,false,true,APPEND,IGNORE"
    })
    void testOperationMapping(
            boolean append,
            boolean retract,
            boolean ignoreDelete,
            OperationType forward,
            OperationType backward)
            throws Exception {
        RowDataSerializationSchema schema =
                retract
                        ? new RowDataSerializationSchema(SinkOperationMode.retract(ignoreDelete))
                        : new RowDataSerializationSchema(append, ignoreDelete);
        RowType rowType = RowType.of(new IntType());
        schema.open(
                new SerializerInitContextImpl(
                        rowType, FlinkConversions.toFlinkRowType(rowType), false));
        for (RowKind kind : RowKind.values()) {
            OperationType expected =
                    kind == RowKind.INSERT || kind == RowKind.UPDATE_AFTER ? forward : backward;
            assertThat(schema.serialize(GenericRowData.ofKind(kind, 1)).getOperationType())
                    .as("operation for %s", kind)
                    .isEqualTo(expected);
        }
    }
}
