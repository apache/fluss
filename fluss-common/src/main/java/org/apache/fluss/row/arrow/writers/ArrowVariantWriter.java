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
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.VarBinaryVector;
import org.apache.fluss.shaded.arrow.org.apache.arrow.vector.complex.StructVector;
import org.apache.fluss.types.variant.Variant;

/** Writes unshredded Variant values into their Arrow storage struct. */
@Internal
public class ArrowVariantWriter extends ArrowFieldWriter {

    private final StructVector structVector;
    private final VarBinaryVector metadataVector;
    private final VarBinaryVector valueVector;

    /** Creates a writer for a Variant storage struct. */
    public ArrowVariantWriter(StructVector structVector) {
        super(structVector);
        this.structVector = structVector;
        this.metadataVector = structVector.getChild("metadata", VarBinaryVector.class);
        this.valueVector = structVector.getChild("value", VarBinaryVector.class);
    }

    @Override
    public void doWrite(int rowIndex, DataGetters getters, int ordinal, boolean handleSafe) {
        Variant variant = getters.getVariant(ordinal);
        metadataVector.setSafe(rowIndex, variant.metadata());
        valueVector.setSafe(rowIndex, variant.value());
        structVector.setIndexDefined(rowIndex);
    }
}
