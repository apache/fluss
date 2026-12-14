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
import org.apache.fluss.types.DataType;

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** A literal top-level Variant field name and its selected nullable type. */
@Internal
public final class ShreddedField {
    private final String fieldName;
    private final DataType shreddedType;

    /** Creates a field selection; dots, brackets and empty names are literal object keys. */
    public ShreddedField(String fieldName, DataType shreddedType) {
        this.fieldName = checkNotNull(fieldName);
        this.shreddedType = checkNotNull(shreddedType).copy(true);
    }

    /** Returns the literal top-level field name. */
    public String getFieldName() {
        return fieldName;
    }

    /** Returns the nullable selected type. Values of other types require residual storage. */
    public DataType getShreddedType() {
        return shreddedType;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ShreddedField)) {
            return false;
        }
        ShreddedField other = (ShreddedField) obj;
        return fieldName.equals(other.fieldName) && shreddedType.equals(other.shreddedType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(fieldName, shreddedType);
    }

    @Override
    public String toString() {
        return fieldName + ": " + shreddedType.asSummaryString();
    }
}
