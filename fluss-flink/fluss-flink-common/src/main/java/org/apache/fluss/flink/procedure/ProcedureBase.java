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

package org.apache.fluss.flink.procedure;

import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.table.procedures.Procedure;

import javax.annotation.Nullable;

import java.time.Instant;

/** Base implementation for flink {@link Procedure}. */
public abstract class ProcedureBase implements Procedure {
    protected Admin admin;
    protected FlussProcedureContext flussProcedureContext;

    void withContext(FlussProcedureContext context) {
        this.flussProcedureContext = context;
        this.admin = context.getAdmin();
    }

    static TablePath parseTablePath(String table, String defaultDatabase) {
        if (table == null) {
            throw new IllegalArgumentException("Table identifier must not be null.");
        }
        String[] identifiers = table.trim().split("\\.", -1);
        TablePath tablePath;
        if (identifiers.length == 1 && !identifiers[0].trim().isEmpty()) {
            tablePath = TablePath.of(defaultDatabase, identifiers[0].trim());
        } else if (identifiers.length == 2
                && !identifiers[0].trim().isEmpty()
                && !identifiers[1].trim().isEmpty()) {
            tablePath = TablePath.of(identifiers[0].trim(), identifiers[1].trim());
        } else {
            throw new IllegalArgumentException(
                    "Table identifier must be in the form 'table' or 'database.table', but was '"
                            + table
                            + "'.");
        }
        tablePath.validate();
        return tablePath;
    }

    /** Converts epoch milliseconds to an {@link Instant}, or null for an unset (-1) time. */
    protected static @Nullable Instant toInstant(long epochMs) {
        return epochMs < 0 ? null : Instant.ofEpochMilli(epochMs);
    }
}
