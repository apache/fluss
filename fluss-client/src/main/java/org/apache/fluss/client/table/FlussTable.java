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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.lookup.Lookup;
import org.apache.fluss.client.lookup.TableLookup;
import org.apache.fluss.client.metadata.ClientSchemaGetter;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.TableScan;
import org.apache.fluss.client.table.writer.Append;
import org.apache.fluss.client.table.writer.BulkLoad;
import org.apache.fluss.client.table.writer.TableAppend;
import org.apache.fluss.client.table.writer.TableBulkLoad;
import org.apache.fluss.client.table.writer.TableUpsert;
import org.apache.fluss.client.table.writer.Upsert;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypeChecks;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The base impl of {@link Table}.
 *
 * @since 0.1
 */
@PublicEvolving
public class FlussTable implements Table {

    private static final int INITIAL_SCHEMA_ID = 1;

    private final FlussConnection conn;
    private final TablePath tablePath;
    private final TableInfo tableInfo;
    private final boolean hasPrimaryKey;
    private final SchemaGetter schemaGetter;

    public FlussTable(FlussConnection conn, TablePath tablePath, TableInfo tableInfo) {
        this.conn = conn;
        this.tablePath = tablePath;
        this.tableInfo = tableInfo;
        this.hasPrimaryKey = tableInfo.hasPrimaryKey();
        this.schemaGetter =
                new ClientSchemaGetter(tablePath, tableInfo.getSchemaInfo(), conn.getAdmin());
    }

    @Override
    public TableInfo getTableInfo() {
        return tableInfo;
    }

    /** Resolves the schema used by a previously planned input row. */
    @Internal
    public SchemaInfo resolveWriteSchema(RowType inputRowType) {
        SchemaInfo current = tableInfo.getSchemaInfo();
        if (inputRowType.getFieldCount() >= current.getSchema().getRowType().getFieldCount()) {
            return current;
        }
        for (int id = current.getSchemaId() - 1; id >= INITIAL_SCHEMA_ID; id--) {
            org.apache.fluss.metadata.Schema historical = schemaGetter.getSchema(id);
            if (historical.getRowType().getFieldCount() < inputRowType.getFieldCount()) {
                break;
            }
            if (DataTypeChecks.equalsIgnoreFieldDescriptionsAndIds(
                    historical.getRowType(), inputRowType)) {
                return new SchemaInfo(historical, id);
            }
        }
        return current;
    }

    @Override
    public Scan newScan() {
        return new TableScan(conn, tableInfo, schemaGetter);
    }

    @Override
    public Lookup newLookup() {
        return new TableLookup(
                tableInfo, schemaGetter, conn.getMetadataUpdater(), conn.getOrCreateLookupClient());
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

    /** Creates a retractable writer using the selected encoding schema. */
    @Internal
    public UpsertWriter createRetractableUpsertWriter(int schemaId, @Nullable int[] targetColumns) {
        checkState(hasPrimaryKey, "Table %s is not a Primary Key Table.", tablePath);
        TableInfo writeTable =
                schemaId == tableInfo.getSchemaId()
                        ? tableInfo
                        : tableInfo.withSchema(schemaId, schemaGetter.getSchema(schemaId));
        return TableUpsert.createRetractableWriter(
                tablePath, writeTable, conn.getOrCreateWriterClient(), targetColumns);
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
    }
}
