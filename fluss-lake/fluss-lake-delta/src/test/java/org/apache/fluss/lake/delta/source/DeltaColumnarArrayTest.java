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

package org.apache.fluss.lake.delta.source;

import org.apache.fluss.lake.delta.utils.DeltaColumnarBatch;
import org.apache.fluss.lake.delta.utils.FlussDataTypeToDeltaDataType;
import org.apache.fluss.lake.delta.utils.FlussRowToDeltaValues;
import org.apache.fluss.row.GenericArray;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link DeltaColumnarArray}. */
class DeltaColumnarArrayTest {

    @Test
    void testToPrimitiveArrays() {
        boolean[] booleans = {true, false, true};
        byte[] bytes = {1, -2, 3};
        short[] shorts = {10, -20, 30};
        int[] ints = {100, -200, 300};
        long[] longs = {1_000L, -2_000L, 3_000L};
        float[] floats = {1.5f, -2.5f, 3.5f};
        double[] doubles = {1.25d, -2.25d, 3.25d};
        RowType rowType =
                RowType.of(
                        DataTypes.ARRAY(DataTypes.BOOLEAN()),
                        DataTypes.ARRAY(DataTypes.TINYINT()),
                        DataTypes.ARRAY(DataTypes.SMALLINT()),
                        DataTypes.ARRAY(DataTypes.INT()),
                        DataTypes.ARRAY(DataTypes.BIGINT()),
                        DataTypes.ARRAY(DataTypes.FLOAT()),
                        DataTypes.ARRAY(DataTypes.DOUBLE()));
        GenericRow flussRow =
                GenericRow.of(
                        new GenericArray(booleans),
                        new GenericArray(bytes),
                        new GenericArray(shorts),
                        new GenericArray(ints),
                        new GenericArray(longs),
                        new GenericArray(floats),
                        new GenericArray(doubles));

        Object[] deltaValues = new FlussRowToDeltaValues(rowType).convert(flussRow);
        DeltaColumnarBatch batch =
                DeltaColumnarBatch.of(
                        FlussDataTypeToDeltaDataType.toDeltaSchema(rowType),
                        Collections.singletonList(deltaValues));
        DeltaColumnarRow row = DeltaColumnarRow.of(batch);
        row.setRowId(0);

        assertThat(row.getArray(0).toBooleanArray()).containsExactly(booleans);
        assertThat(row.getArray(1).toByteArray()).containsExactly(bytes);
        assertThat(row.getArray(2).toShortArray()).containsExactly(shorts);
        assertThat(row.getArray(3).toIntArray()).containsExactly(ints);
        assertThat(row.getArray(4).toLongArray()).containsExactly(longs);
        assertThat(row.getArray(5).toFloatArray()).containsExactly(floats);
        assertThat(row.getArray(6).toDoubleArray()).containsExactly(doubles);
    }
}
