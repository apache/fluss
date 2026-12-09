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
public final class ShreddedVariantColumnVector<V> implements VariantColumnVector {
    private final VectorAccess<V> access;
    private final V variantVector;
    private final V metadataVector;
    private final V residualVector;
    private final V typedVector;
    private final List<V> fields;
    private final List<V> fallbacks = new ArrayList<>();
    private final List<V> scalars = new ArrayList<>();

    /** Creates a reader from a validated physical Variant layout. */
    public ShreddedVariantColumnVector(V vector, VectorAccess<V> access) {
        this.access = access;
        variantVector = vector;
        metadataVector = access.child(vector, "metadata");
        residualVector = access.child(vector, "value");
        typedVector = access.child(vector, "typed_value");
        fields = access.children(typedVector);
        for (V field : fields) {
            fallbacks.add(access.child(field, "value"));
            scalars.add(access.child(field, "typed_value"));
        }
    }

    /** Creates a reader for shaded Arrow vectors. */
    public static ShreddedVariantColumnVector<FieldVector> create(StructVector vector) {
        ArrowVariantShredding.validateVariantField(vector.getField());
        return new ShreddedVariantColumnVector<>(
                vector,
                new VectorAccess<FieldVector>() {
                    @Override
                    public FieldVector child(FieldVector parent, String name) {
                        return ((StructVector) parent).getChild(name);
                    }

                    @Override
                    public List<FieldVector> children(FieldVector parent) {
                        return parent.getChildrenFromFields();
                    }

                    @Override
                    public String name(FieldVector child) {
                        return child.getName();
                    }

                    @Override
                    public boolean isNull(FieldVector child, int row) {
                        return child.isNull(row);
                    }

                    @Override
                    public byte[] binary(FieldVector child, int row) {
                        return ((VarBinaryVector) child).get(row);
                    }

                    @Override
                    public byte[] scalar(FieldVector child, int row) {
                        return ArrowVariantShredding.readTyped(child, row);
                    }
                });
    }

    /** Access to shaded or unshaded Arrow vectors without duplicating reconstruction rules. */
    public interface VectorAccess<V> {
        /** Returns a named struct child. */
        V child(V parent, String name);

        /** Returns struct children in physical order. */
        List<V> children(V parent);

        /** Returns a child's field name. */
        String name(V vector);

        /** Returns whether the row is null. */
        boolean isNull(V vector, int row);

        /** Copies a binary value out of the vector. */
        byte[] binary(V vector, int row);

        /** Encodes a typed scalar using its original Variant primitive width. */
        byte[] scalar(V vector, int row);
    }

    @Override
    public boolean isNullAt(int index) {
        return access.isNull(variantVector, index);
    }

    @Override
    public Variant getVariant(int index) {
        if (isNullAt(index)) {
            return null;
        }
        // Binary getters copy Arrow buffers; reconstructed values outlive the current batch.
        byte[] metadata = access.binary(metadataVector, index);
        byte[] residual = access.binary(residualVector, index);
        checkArgument(metadata != null, "Missing Variant metadata.");
        if (access.isNull(typedVector, index)) {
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
        for (int i = 0; i < fields.size(); i++) {
            checkArgument(!access.isNull(fields.get(i), index), "Missing shredded field struct.");
            boolean hasTyped = !access.isNull(scalars.get(i), index);
            boolean hasFallback = !access.isNull(fallbacks.get(i), index);
            checkArgument(!hasTyped || !hasFallback, "Ambiguous shredded field value.");
            if (!hasTyped && !hasFallback) {
                continue;
            }
            String name = access.name(fields.get(i));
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
                                    ? access.scalar(scalars.get(i), index)
                                    : access.binary(fallbacks.get(i), index)));
        }
        if (dictionary != null) {
            metadata = VariantUtil.buildMetadata(dictionary);
        }
        return new Variant(metadata, VariantUtil.encodeObject(metadata, ids, values));
    }
}
