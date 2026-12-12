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

package org.apache.fluss.lake.paimon.utils;

import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.paimon.arrow.ArrowBundleRecords;
import org.apache.paimon.arrow.converter.Arrow2PaimonVectorConverter;
import org.apache.paimon.arrow.converter.Arrow2PaimonVectorConverter.Arrow2PaimonVectorConvertorVisitor;
import org.apache.paimon.arrow.reader.ArrowBatchReader;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VariantType;

import java.util.Iterator;

/** Arrow records using Paimon's converters with Fluss-specific Variant reconstruction. */
public final class FlussArrowBundleRecords extends ArrowBundleRecords {

    private static final Arrow2PaimonVectorConvertorVisitor VISITOR =
            new Arrow2PaimonVectorConvertorVisitor() {
                @Override
                public Arrow2PaimonVectorConverter visit(VariantType variantType) {
                    Arrow2PaimonVectorConverter binaryConverter =
                            visit(
                                    RowType.builder()
                                            .field("value", DataTypes.BYTES())
                                            .field("metadata", DataTypes.BYTES())
                                            .build());
                    return vector ->
                            ((StructVector) vector).getChild("typed_value") == null
                                    ? binaryConverter.convertVector(vector)
                                    : new ArrowVariantColumnVector((StructVector) vector);
                }
            };

    /** Creates records with exact field-name matching, including case. */
    public FlussArrowBundleRecords(VectorSchemaRoot root, RowType rowType) {
        super(root, rowType, true);
    }

    @Override
    public Iterator<InternalRow> iterator() {
        return new ArrowBatchReader(getRowType(), true, VISITOR)
                .readBatch(getVectorSchemaRoot())
                .iterator();
    }
}
