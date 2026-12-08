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

package org.apache.fluss.server.kv.rowmerger;

import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.row.InternalRow;

import javax.annotation.Nullable;

/** A row merger that supports field-level retraction. */
public interface RetractRowMerger extends RowMerger {

    /**
     * Applies the field-level retract rules to an input contribution.
     *
     * <p>Retraction does not restore historical values or implicitly delete an all-null aggregate
     * row. An absent row starts with null field accumulators, so a retract can create a row.
     *
     * @param oldValue the current accumulated value, or null if the key has no row
     * @param retractValue the value to retract
     * @return the aggregate row after retraction
     */
    BinaryValue retract(@Nullable BinaryValue oldValue, BinaryValue retractValue);

    /** Compares the before and after images of a retraction in the configured target schema. */
    boolean targetRowsEqual(InternalRow before, InternalRow after);

    /**
     * Validates that the participating fields in the input schema can be retracted.
     *
     * @param inputSchemaId schema ID of the retract record
     * @throws InvalidKvMutationException if a participating field cannot retract
     */
    void validateRetract(short inputSchemaId);
}
