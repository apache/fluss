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

package org.apache.fluss.row.arrow.vectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.row.arrow.ArrowVariantShredding;
import org.apache.fluss.row.columnar.VariantColumnVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.FieldVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VarBinaryVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.complex.StructVector;
import org.apache.fluss.types.variant.Variant;
import org.apache.fluss.types.variant.VariantUtil;
import org.apache.fluss.utils.ByteArraySlice;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Reconstructs complete Variant values using the physical layout carried by the batch. */
@Internal
public final class ShreddedVariantColumnVector implements VariantColumnVector {
    private final StructVector variantVector;
    private final VarBinaryVector metadataVector;
    private final VarBinaryVector residualVector;
    private final StructVector typedVector;
    private final StructVector[] fields;
    private final VarBinaryVector[] fallbacks;
    private final FieldVector[] scalars;

    /** Creates a reader from the batch's physical Variant layout. */
    public ShreddedVariantColumnVector(StructVector vector) {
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
            fallbacks[i] = fields[i].getChild("value", VarBinaryVector.class);
            scalars[i] = fields[i].getChild("typed_value");
        }
    }

    @Override
    public boolean isNullAt(int index) {
        return variantVector.isNull(index);
    }

    @Override
    public Variant getVariant(int index) {
        if (isNullAt(index)) {
            return null;
        }
        // Binary getters copy Arrow buffers; reconstructed values outlive the current batch.
        byte[] metadata = metadataVector.get(index);
        byte[] residual = residualVector.get(index);
        checkArgument(metadata != null, "Missing Variant metadata.");
        if (typedVector.isNull(index)) {
            checkArgument(residual != null, "Missing Variant value.");
            return new Variant(metadata, residual);
        }
        List<Integer> ids = new ArrayList<>();
        List<ByteArraySlice> values = new ArrayList<>();
        Set<Integer> present = new HashSet<>();
        if (residual != null) {
            checkArgument(
                    VariantUtil.basicType(residual, 0) == VariantUtil.BASIC_TYPE_OBJECT,
                    "A shredded Variant residual must be an object.");
            for (int i = 0; i < VariantUtil.objectSize(residual, 0); i++) {
                int id = VariantUtil.objectFieldId(residual, 0, i);
                int offset = VariantUtil.objectFieldValueOffset(residual, 0, i);
                ids.add(id);
                present.add(id);
                values.add(
                        ByteArraySlice.wrap(
                                residual, offset, VariantUtil.valueSize(residual, offset)));
            }
        }
        List<String> dictionary = null;
        for (int i = 0; i < fields.length; i++) {
            checkArgument(!fields[i].isNull(index), "Missing shredded field struct.");
            boolean hasTyped = !scalars[i].isNull(index);
            boolean hasFallback = !fallbacks[i].isNull(index);
            checkArgument(!hasTyped || !hasFallback, "Ambiguous shredded field value.");
            if (!hasTyped && !hasFallback) {
                continue;
            }
            String name = fields[i].getName();
            int id = VariantUtil.findFieldId(metadata, name);
            if (id < 0) {
                // External writers may omit names stored only in the physical schema. Append
                // them without renumbering dictionary IDs referenced by binary nested values.
                if (dictionary == null) {
                    dictionary = new ArrayList<>();
                    for (int j = 0; j < VariantUtil.metadataDictSize(metadata); j++) {
                        dictionary.add(VariantUtil.metadataFieldName(metadata, j));
                    }
                }
                id = dictionary.size();
                dictionary.add(name);
            }
            checkArgument(
                    present.add(id), "Field occurs in both typed data and residual: %s", name);
            ids.add(id);
            values.add(
                    ByteArraySlice.wrap(
                            hasTyped
                                    ? ArrowVariantShredding.readTyped(scalars[i], index)
                                    : fallbacks[i].get(index)));
        }
        if (dictionary != null) {
            metadata = VariantUtil.buildMetadata(dictionary);
        }
        return new Variant(metadata, VariantUtil.encodeObject(metadata, ids, values));
    }
}
