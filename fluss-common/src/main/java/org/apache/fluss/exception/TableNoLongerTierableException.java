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

package org.apache.fluss.exception;

import org.apache.fluss.annotation.PublicEvolving;

import javax.annotation.Nullable;

/**
 * Thrown when a table with deletion vectors can no longer be tiered safely, for example because its
 * lake table's history cannot be traced back to the snapshot Fluss registered last.
 */
@PublicEvolving
public class TableNoLongerTierableException extends FlussRuntimeException {

    private static final long serialVersionUID = 1L;

    @Nullable private final Long lakeSnapshotId;

    public TableNoLongerTierableException(String message) {
        this(message, null);
    }

    public TableNoLongerTierableException(String message, @Nullable Long lakeSnapshotId) {
        super(message);
        this.lakeSnapshotId = lakeSnapshotId;
    }

    /** Returns the lake snapshot the table was tiered up to, -1 for none, or null if unknown. */
    @Nullable
    public Long lakeSnapshotId() {
        return lakeSnapshotId;
    }
}
