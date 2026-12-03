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

package org.apache.fluss.row.arrow.writers;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.row.DataGetters;
import org.apache.fluss.row.arrow.ArrowVariantShredding;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.FieldVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VarBinaryVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.complex.StructVector;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantUtil;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Writes top-level object fields into typed children, binary fallbacks and a residual object. */
@Internal
public final class ArrowShreddedVariantWriter extends ArrowFieldWriter {
    private final StructVector variantVector;
    private final VarBinaryVector metadataVector;
    private final VarBinaryVector residualVector;
    private final StructVector typedVector;
    private final Map<String, Integer> fieldIndexes = new HashMap<>();
    private final StructVector[] fields;
    private final VarBinaryVector[] fallbacks;
    private final FieldVector[] scalars;

    /** Creates a writer from the batch's physical Variant layout. */
    public ArrowShreddedVariantWriter(StructVector vector) {
        super(vector);
        ArrowVariantShredding.validateVariantField(vector.getField());
        variantVector = vector;
        metadataVector = vector.getChild("metadata", VarBinaryVector.class);
        residualVector = vector.getChild("value", VarBinaryVector.class);
        typedVector = vector.getChild("typed_value", StructVector.class);
        List<FieldVector> children = typedVector.getChildrenFromFields();
        fields = new StructVector[children.size()];
        fallbacks = new VarBinaryVector[children.size()];
        scalars = new FieldVector[children.size()];
        for (int i = 0; i < children.size(); i++) {
            fields[i] = (StructVector) children.get(i);
            fieldIndexes.put(fields[i].getName(), i);
            fallbacks[i] = fields[i].getChild("value", VarBinaryVector.class);
            scalars[i] = fields[i].getChild("typed_value");
        }
    }

    @Override
    public void doWrite(int rowIndex, DataGetters getters, int ordinal, boolean handleSafe) {
        Variant variant = getters.getVariant(ordinal);
        byte[] metadata = variant.metadata();
        byte[] value = variant.value();
        variantVector.setIndexDefined(rowIndex);
        metadataVector.setSafe(rowIndex, metadata);
        if (VariantUtil.basicType(value, 0) != VariantUtil.BASIC_TYPE_OBJECT
                || !VariantUtil.hasCanonicalObjectLayout(metadata, value)) {
            // Binary fallback preserves object headers and payload order as well as values.
            residualVector.setSafe(rowIndex, value);
            typedVector.setNull(rowIndex);
            return;
        }

        // A defined typed_value distinguishes an empty object from SQL NULL and JSON null.
        typedVector.setIndexDefined(rowIndex);
        for (int i = 0; i < fields.length; i++) {
            fields[i].setIndexDefined(rowIndex);
            fallbacks[i].setNull(rowIndex);
            scalars[i].setNull(rowIndex);
        }
        List<Integer> residualIds = new ArrayList<>();
        List<byte[]> residualValues = new ArrayList<>();
        int size = VariantUtil.objectSize(value, 0);
        for (int i = 0; i < size; i++) {
            int fieldId = VariantUtil.objectFieldId(value, 0, i);
            int offset = VariantUtil.objectFieldValueOffset(value, 0, i);
            Integer selected = fieldIndexes.get(VariantUtil.metadataFieldName(metadata, fieldId));
            if (selected == null) {
                residualIds.add(fieldId);
                residualValues.add(
                        Arrays.copyOfRange(
                                value, offset, offset + VariantUtil.valueSize(value, offset)));
            } else if (!ArrowVariantShredding.writeTyped(
                    scalars[selected], rowIndex, value, offset)) {
                // This includes JSON null: null in both children means a missing field.
                fallbacks[selected].setSafe(
                        rowIndex, value, offset, VariantUtil.valueSize(value, offset));
            }
        }
        if (residualIds.isEmpty()) {
            residualVector.setNull(rowIndex);
        } else {
            // Retain the original dictionary so nested values keep their field IDs.
            residualVector.setSafe(
                    rowIndex, VariantUtil.encodeObject(metadata, residualIds, residualValues));
        }
    }
}
