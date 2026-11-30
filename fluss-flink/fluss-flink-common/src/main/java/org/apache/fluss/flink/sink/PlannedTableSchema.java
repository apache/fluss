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

package org.apache.fluss.flink.sink;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableInfo;

import java.io.Serializable;

/** Identity of the Fluss schema used to plan a SQL sink. */
@Internal
public final class PlannedTableSchema implements Serializable {
    private static final long serialVersionUID = 1L;

    private final long tableId;
    private final int schemaId;

    /** Creates a binding to the supplied table and schema IDs. */
    public PlannedTableSchema(long tableId, int schemaId) {
        this.tableId = tableId;
        this.schemaId = schemaId;
    }

    /** Returns whether the current table contains the planned schema version. */
    public boolean isVersionOf(TableInfo current) {
        return tableId == current.getTableId() && schemaId <= current.getSchemaId();
    }

    /** Returns the schema ID used during planning. */
    public int getSchemaId() {
        return schemaId;
    }
}
