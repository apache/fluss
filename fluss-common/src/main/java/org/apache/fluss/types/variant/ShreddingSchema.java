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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * An immutable inferred layout for one Variant column, ordered by literal field name using {@link
 * String#compareTo(String)}. This internal model does not define a persisted encoding.
 */
@Internal
public final class ShreddingSchema {
    private final String variantColumnName;
    private final List<ShreddedField> fields;

    /** Creates a layout with unique field names, independent of the supplied list order. */
    public ShreddingSchema(String variantColumnName, List<ShreddedField> fields) {
        this.variantColumnName = checkNotNull(variantColumnName);
        List<ShreddedField> sorted = new ArrayList<>(checkNotNull(fields));
        for (ShreddedField field : sorted) {
            checkNotNull(field);
        }
        sorted.sort(Comparator.comparing(ShreddedField::getFieldName));
        for (int i = 1; i < sorted.size(); i++) {
            checkArgument(
                    !sorted.get(i - 1).getFieldName().equals(sorted.get(i).getFieldName()),
                    "Duplicate shredded field: %s",
                    sorted.get(i).getFieldName());
        }
        this.fields = Collections.unmodifiableList(sorted);
    }

    /** Returns the Variant column name. */
    public String getVariantColumnName() {
        return variantColumnName;
    }

    /** Returns the immutable, canonically ordered field selections. */
    public List<ShreddedField> getFields() {
        return fields;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ShreddingSchema)) {
            return false;
        }
        ShreddingSchema other = (ShreddingSchema) obj;
        return variantColumnName.equals(other.variantColumnName) && fields.equals(other.fields);
    }

    @Override
    public int hashCode() {
        return Objects.hash(variantColumnName, fields);
    }

    @Override
    public String toString() {
        return variantColumnName + ": " + fields;
    }
}
