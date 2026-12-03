/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.client.metadata;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.concurrent.FutureUtils;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** A table-instance-scoped cache containing only schemas verified against its physical ID. */
@Internal
public final class PhysicalTableSchemaGetter implements SchemaGetter {
    private final TablePath tablePath;
    private final long tableId;
    private final Admin admin;
    private final Duration timeout;
    private final Map<Integer, CompletableFuture<SchemaInfo>> schemas = new ConcurrentHashMap<>();
    private volatile SchemaInfo latestSchema;

    private PhysicalTableSchemaGetter(TableInfo tableInfo, Admin admin, Duration timeout) {
        this.tablePath = tableInfo.getTablePath();
        this.tableId = tableInfo.getTableId();
        this.admin = admin;
        this.timeout = timeout;
        this.latestSchema = tableInfo.getSchemaInfo();
        schemas.put(latestSchema.getSchemaId(), CompletableFuture.completedFuture(latestSchema));
    }

    /** Verifies the captured schema before constructing any encoder or decoder that trusts it. */
    public static PhysicalTableSchemaGetter create(
            TableInfo tableInfo, Admin admin, Duration timeout) {
        SchemaInfo verified =
                await(
                        admin.getTableSchema(
                                tableInfo.getTablePath(),
                                tableInfo.getTableId(),
                                tableInfo.getSchemaId()),
                        timeout);
        if (!verified.equals(tableInfo.getSchemaInfo())) {
            throw new FlussRuntimeException(
                    "The captured schema does not match the physical table; obtain a new Table.");
        }
        return new PhysicalTableSchemaGetter(tableInfo, admin, timeout);
    }

    @Override
    public Schema getSchema(int schemaId) {
        return await(getSchemaInfoAsync(schemaId), timeout).getSchema();
    }

    @Override
    public CompletableFuture<SchemaInfo> getSchemaInfoAsync(int schemaId) {
        CompletableFuture<SchemaInfo> shared = schemas.get(schemaId);
        if (shared == null) {
            shared = schemas.computeIfAbsent(schemaId, this::fetchSchema);
            // Register cleanup after insertion, even if the RPC already failed synchronously.
            CompletableFuture<SchemaInfo> request = shared;
            shared =
                    request.whenComplete(
                            (schema, error) -> {
                                if (error != null) {
                                    schemas.remove(schemaId, request);
                                }
                            });
        }
        // A caller may cancel its own lookup without cancelling the shared request.
        return shared.thenApply(schema -> schema);
    }

    private CompletableFuture<SchemaInfo> fetchSchema(int schemaId) {
        return FutureUtils.orTimeout(
                        admin.getTableSchema(tablePath, tableId, schemaId),
                        timeout.toMillis(),
                        TimeUnit.MILLISECONDS,
                        "Timed out fetching schema " + schemaId + " for table " + tableId)
                .thenApply(this::updateLatestSchema);
    }

    private synchronized SchemaInfo updateLatestSchema(SchemaInfo schema) {
        if (schema.getSchemaId() > latestSchema.getSchemaId()) {
            latestSchema = schema;
        }
        return schema;
    }

    @Override
    public SchemaInfo getLatestSchemaInfo() {
        return latestSchema;
    }

    @Override
    public SchemaInfo refreshLatestSchemaInfo() {
        throw new UnsupportedOperationException(
                "Physical lookup uses explicitly identified schemas.");
    }

    @Override
    public void release() {}

    private static SchemaInfo await(CompletableFuture<SchemaInfo> future, Duration timeout) {
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FlussRuntimeException(
                    "Interrupted while verifying a physical table schema.", e);
        } catch (ExecutionException e) {
            Throwable cause = ExceptionUtils.stripFutureException(e);
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            throw new FlussRuntimeException("Failed to verify a physical table schema.", cause);
        } catch (TimeoutException e) {
            throw new FlussRuntimeException("Timed out verifying a physical table schema.", e);
        }
    }
}
