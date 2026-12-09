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

/** Last value aggregator - always returns the input field value. */
public class FieldLastValueAgg extends FieldAggregator {

    private static final long serialVersionUID = 1L;

    public FieldLastValueAgg(DataType dataType) {
        super(dataType);
    }

    @Override
    public Object agg(Object accumulator, Object inputField) {
        return inputField;
    }

    @Override
    public boolean supportsRetract() {
        return true;
    }

    @Override
    public void validateRetract(String columnName, DataType targetType, DataType inputType) {
        if (!targetType.isNullable()) {
            throw new InvalidKvMutationException(
                    "Cannot retract field '"
                            + columnName
                            + "': the result is NULL for a NOT NULL column.");
        }
    }

    /**
     * Retracts by unconditionally clearing the accumulator to {@code null}, regardless of whether
     * {@code retractField} matches the current accumulator. This follows Paimon's field rule:
     * {@code last_value} neither tracks prior values nor restores them after a retract.
     */
    @Override
    public Object retract(Object accumulator, Object retractField) {
        return null;
    }
}
