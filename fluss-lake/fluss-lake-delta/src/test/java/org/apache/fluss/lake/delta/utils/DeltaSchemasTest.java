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

package org.apache.fluss.lake.delta.utils;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link DeltaSchemas}. */
class DeltaSchemasTest {

    @Test
    void testWithoutCommentsInNestedTypes() {
        FieldMetadata comment = FieldMetadata.builder().putString("comment", "user id").build();

        assertThat(DeltaSchemas.withoutComments(nestedSchema(comment)))
                .isEqualTo(nestedSchema(FieldMetadata.empty()));
    }

    @Test
    void testWithoutCommentsKeepsOtherMetadata() {
        FieldMetadata mapping =
                FieldMetadata.builder().putLong("delta.columnMapping.id", 1L).build();
        FieldMetadata both =
                FieldMetadata.builder()
                        .fromMetadata(mapping)
                        .putString("comment", "user id")
                        .build();

        assertThat(DeltaSchemas.withoutComments(nestedSchema(both)))
                .isEqualTo(nestedSchema(mapping));
    }

    /** Returns a schema whose nested field 'id' has given metadata. */
    private static StructType nestedSchema(FieldMetadata metadata) {
        StructType struct = new StructType().add("id", IntegerType.INTEGER, true, metadata);
        return new StructType()
                .add("in_struct", struct)
                .add("in_array", new ArrayType(struct, true))
                .add("in_map", new MapType(StringType.STRING, struct, true));
    }
}
