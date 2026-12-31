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

package org.apache.fluss.types;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the {@link org.apache.fluss.types.DataTypeVisitor} interface. */
public class DataTypeVisitorTest {

    @Test
    void testExistingVisitorRejectsVariant() {
        DataTypeVisitor<String> visitor = new LegacyVisitor();
        assertThat(DataTypes.INT().accept(visitor)).isEqualTo("INT");
        assertThatThrownBy(() -> DataTypes.VARIANT().accept(visitor))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("VARIANT is not supported by " + LegacyVisitor.class.getName());
    }

    @Test
    void testDataTypeDefaultVisitor() {
        DataType[] allTypes =
                new DataType[] {
                    DataTypes.BOOLEAN(),
                    DataTypes.TINYINT(),
                    DataTypes.SMALLINT(),
                    DataTypes.INT(),
                    DataTypes.BIGINT(),
                    DataTypes.DECIMAL(2, 1),
                    DataTypes.FLOAT(),
                    DataTypes.DOUBLE(),
                    DataTypes.DATE(),
                    DataTypes.TIME(),
                    DataTypes.TIMESTAMP(),
                    DataTypes.TIMESTAMP_LTZ(),
                    DataTypes.CHAR(5),
                    DataTypes.BINARY(10),
                    DataTypes.STRING(),
                    DataTypes.BYTES(),
                    DataTypes.VARIANT(),
                    DataTypes.ARRAY(DataTypes.INT()),
                    DataTypes.MAP(DataTypes.INT(), DataTypes.INT()),
                    DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))
                };

        String[] typeStrings = {
            "BOOLEAN",
            "TINYINT",
            "SMALLINT",
            "INT",
            "BIGINT",
            "DECIMAL(2, 1)",
            "FLOAT",
            "DOUBLE",
            "DATE",
            "TIME(0)",
            "TIMESTAMP(6)",
            "TIMESTAMP_LTZ(6)",
            "CHAR(5)",
            "BINARY(10)",
            "STRING",
            "BYTES",
            "VARIANT",
            "ARRAY<INT>",
            "MAP<INT NOT NULL, INT>",
            "ROW<`a` INT>"
        };

        for (int i = 0; i < allTypes.length; i++) {
            assertThat(allTypes[i].accept(new ToStringVisitor())).isEqualTo(typeStrings[i]);
        }
    }

    // ----------------------------------------------------------------------------------------

    /** A toString() visitor for DataType. */
    static class ToStringVisitor extends DataTypeDefaultVisitor<String> {
        @Override
        protected String defaultMethod(DataType dataType) {
            return dataType.toString();
        }
    }

    /** A visitor implementing only the types supported before VARIANT was introduced. */
    private static class LegacyVisitor implements DataTypeVisitor<String> {

        @Override
        public String visit(CharType charType) {
            return charType.asSerializableString();
        }

        @Override
        public String visit(StringType stringType) {
            return stringType.asSerializableString();
        }

        @Override
        public String visit(BooleanType booleanType) {
            return booleanType.asSerializableString();
        }

        @Override
        public String visit(BinaryType binaryType) {
            return binaryType.asSerializableString();
        }

        @Override
        public String visit(BytesType bytesType) {
            return bytesType.asSerializableString();
        }

        @Override
        public String visit(DecimalType decimalType) {
            return decimalType.asSerializableString();
        }

        @Override
        public String visit(TinyIntType tinyIntType) {
            return tinyIntType.asSerializableString();
        }

        @Override
        public String visit(SmallIntType smallIntType) {
            return smallIntType.asSerializableString();
        }

        @Override
        public String visit(IntType intType) {
            return intType.asSerializableString();
        }

        @Override
        public String visit(BigIntType bigIntType) {
            return bigIntType.asSerializableString();
        }

        @Override
        public String visit(FloatType floatType) {
            return floatType.asSerializableString();
        }

        @Override
        public String visit(DoubleType doubleType) {
            return doubleType.asSerializableString();
        }

        @Override
        public String visit(DateType dateType) {
            return dateType.asSerializableString();
        }

        @Override
        public String visit(TimeType timeType) {
            return timeType.asSerializableString();
        }

        @Override
        public String visit(TimestampType timestampType) {
            return timestampType.asSerializableString();
        }

        @Override
        public String visit(LocalZonedTimestampType localZonedTimestampType) {
            return localZonedTimestampType.asSerializableString();
        }

        @Override
        public String visit(ArrayType arrayType) {
            return arrayType.asSerializableString();
        }

        @Override
        public String visit(MapType mapType) {
            return mapType.asSerializableString();
        }

        @Override
        public String visit(RowType rowType) {
            return rowType.asSerializableString();
        }
    }
}
