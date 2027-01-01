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

package org.apache.fluss.client.table;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.lookup.Lookup;
import org.apache.fluss.client.lookup.TableLookup;
import org.apache.fluss.client.metadata.ClientSchemaGetter;
import org.apache.fluss.client.metadata.PhysicalTableSchemaGetter;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.TableScan;
import org.apache.fluss.client.table.writer.Append;
import org.apache.fluss.client.table.writer.BulkLoad;
import org.apache.fluss.client.table.writer.TableAppend;
import org.apache.fluss.client.table.writer.TableBulkLoad;
import org.apache.fluss.client.table.writer.TableUpsert;
import org.apache.fluss.client.table.writer.Upsert;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;

import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.utils.Preconditions.checkState;
import static org.apache.fluss.utils.concurrent.FutureUtils.completedExceptionally;

/**
 * The base impl of {@link Table}.
 *
 * @since 0.1
 */
@PublicEvolving
public class FlussTable implements Table {

    private final FlussConnection conn;
    private final TablePath tablePath;
    private final TableInfo tableInfo;
    private final boolean hasPrimaryKey;
    private final SchemaGetter schemaGetter;
    private volatile PhysicalTableSchemaGetter physicalSchemaGetter;

    public FlussTable(FlussConnection conn, TablePath tablePath, TableInfo tableInfo) {
        this.conn = conn;
        this.tablePath = tablePath;
        this.tableInfo = tableInfo;
        this.hasPrimaryKey = tableInfo.hasPrimaryKey();
        this.schemaGetter =
                tableInfo.isIndexTable()
                        ? new IndexSchemaGetter(tableInfo.getSchemaInfo())
                        : new ClientSchemaGetter(
                                tablePath, tableInfo.getSchemaInfo(), conn.getAdmin());
    }

    @Override
    public TableInfo getTableInfo() {
        return tableInfo;
    }

    @Override
    public Scan newScan() {
        return new TableScan(conn, tableInfo, schemaGetter);
    }

    @Override
    public Lookup newLookup() {
        return new TableLookup(tableInfo, schemaGetter, conn, this::getPhysicalSchemaGetter);
    }

    private SchemaGetter getPhysicalSchemaGetter() {
        PhysicalTableSchemaGetter getter = physicalSchemaGetter;
        if (getter == null) {
            // Do not hold the publication lock while waiting for metadata RPCs.
            PhysicalTableSchemaGetter verified =
                    PhysicalTableSchemaGetter.create(
                            tableInfo,
                            conn.getAdmin(),
                            conn.getConfiguration().get(ConfigOptions.CLIENT_REQUEST_TIMEOUT));
            synchronized (this) {
                if (physicalSchemaGetter == null) {
                    physicalSchemaGetter = verified;
                }
                getter = physicalSchemaGetter;
            }
        }
        return getter;
    }

    @Override
    public Append newAppend() {
        checkState(
                !hasPrimaryKey,
                "Table %s is not a Log Table and doesn't support AppendWriter.",
                tablePath);
        return new TableAppend(tablePath, tableInfo, conn.getOrCreateWriterClient());
    }

    @Override
    public Upsert newUpsert() {
        checkState(
                hasPrimaryKey,
                "Table %s is not a Primary Key Table and doesn't support UpsertWriter.",
                tablePath);
        return new TableUpsert(tablePath, tableInfo, conn.getOrCreateWriterClient());
    }

    @Override
    public BulkLoad newBulkLoad() {
        return new TableBulkLoad(
                tablePath,
                tableInfo.getTableId(),
                conn.getMetadataUpdater(),
                conn.getConfiguration());
    }

    @Override
    public void close() throws Exception {
        // do nothing
        schemaGetter.release();
        if (physicalSchemaGetter != null) {
            physicalSchemaGetter.release();
        }
    }

    /** Index schemas are derived locally; the catalog path resolves to the owner. */
    private static final class IndexSchemaGetter implements SchemaGetter {
        private final SchemaInfo info;

        private IndexSchemaGetter(SchemaInfo info) {
            this.info = info;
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
}
