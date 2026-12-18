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

package org.apache.fluss.server.metadata;

import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;

import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.utils.concurrent.FutureUtils.completedExceptionally;

/** Resolves the single in-memory schema of a physical index or system namespace. */
public final class FixedSchemaGetter implements SchemaGetter {
    private final SchemaInfo info;

    /** Binds the schema to its physical ID. */
    public FixedSchemaGetter(int schemaId, Schema schema) {
        info = new SchemaInfo(schema, schemaId);
    }

    @Override
    public Schema getSchema(int schemaId) {
        if (schemaId != info.getSchemaId()) {
            throw new SchemaNotExistException("Unknown schema ID: " + schemaId);
        }
        return info.getSchema();
    }

    @Override
    public CompletableFuture<SchemaInfo> getSchemaInfoAsync(int schemaId) {
        return schemaId == info.getSchemaId()
                ? CompletableFuture.completedFuture(info)
                : completedExceptionally(
                        new SchemaNotExistException("Unknown schema ID: " + schemaId));
    }

    @Override
    public SchemaInfo getLatestSchemaInfo() {
        return info;
    }

    @Override
    public SchemaInfo refreshLatestSchemaInfo() {
        return info;
    }

    @Override
    public void release() {}
}
