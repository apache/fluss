/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.kv.rowmerger.aggregate.functions;

/* This file is based on source code of Apache Paimon Project (https://paimon.apache.org/), licensed by the Apache
 * Software Foundation (ASF) under the Apache License, Version 2.0. See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership. */

import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.types.DataType;

/**
 * Last non-null value aggregator - returns the input field if not null, otherwise keeps the
 * accumulator.
 */
public class FieldLastNonNullValueAgg extends FieldAggregator {

    private static final long serialVersionUID = 1L;

    public FieldLastNonNullValueAgg(DataType dataType) {
        super(dataType);
    }

    @Override
    public Object agg(Object accumulator, Object inputField) {
        return (inputField == null) ? accumulator : inputField;
    }

    @Override
    public boolean supportsRetract() {
        return true;
    }

    @Override
    public void validateRetract(String columnName, DataType targetType, DataType inputType) {
        if (!targetType.isNullable() && !inputType.isNullable()) {
            throw new InvalidKvMutationException(
                    "Cannot retract field '"
                            + columnName
                            + "': the result is NULL for a NOT NULL column.");
        }
    }

    /**
     * Retracts by clearing the accumulator to {@code null} when {@code retractField} is non-null.
     * If {@code retractField} is null, the accumulator is unchanged (consistent with the forward
     * path which ignores null inputs). This follows Paimon's field rule and does not restore an
     * earlier value or require the retract input to match the accumulator.
     */
    @Override
    public Object retract(Object accumulator, Object retractField) {
        return retractField != null ? null : accumulator;
    }
}
