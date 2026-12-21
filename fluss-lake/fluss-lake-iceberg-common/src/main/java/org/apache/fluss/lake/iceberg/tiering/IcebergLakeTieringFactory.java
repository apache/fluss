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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.TieringTableValidator;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.utils.IOUtils;

import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;

import java.io.IOException;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;

/** Implementation of {@link LakeTieringFactory} for Iceberg. */
public class IcebergLakeTieringFactory
        implements LakeTieringFactory<IcebergWriteResult, IcebergCommittable>,
                TieringTableValidator {

    private static final long serialVersionUID = 1L;

    private final IcebergCatalogProvider icebergCatalogProvider;

    public IcebergLakeTieringFactory(Configuration icebergConfig) {
        this.icebergCatalogProvider = new IcebergCatalogProvider(icebergConfig);
    }

    @Override
    public LakeWriter<IcebergWriteResult> createLakeWriter(WriterInitContext writerInitContext)
            throws IOException {
        return new IcebergLakeWriter(icebergCatalogProvider, writerInitContext);
    }

    @Override
    public void validateTable(TableInfo tableInfo) throws IOException {
        Catalog icebergCatalog = icebergCatalogProvider.get();
        try {
            Table icebergTable = icebergCatalog.loadTable(toIceberg(tableInfo.getLakeTablePath()));
            IcebergPartitionSpecValidator.validate(
                    icebergTable.schema(), icebergTable.spec(), tableInfo);
        } finally {
            if (icebergCatalog instanceof AutoCloseable) {
                IOUtils.closeQuietly(
                        (AutoCloseable) icebergCatalog, "iceberg-catalog-table-validator");
            }
        }
    }

    @Override
    public SimpleVersionedSerializer<IcebergWriteResult> getWriteResultSerializer() {
        return new IcebergWriteResultSerializer();
    }

    @Override
    public LakeCommitter<IcebergWriteResult, IcebergCommittable> createLakeCommitter(
            CommitterInitContext committerInitContext) throws IOException {
        TableInfo info = committerInitContext.tableInfo();
        boolean deletionVectors =
                info.getProperties().get(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED);
        boolean autoExpire =
                deletionVectors
                        && (info.getTableConfig().isDataLakeAutoExpireSnapshot()
                                || committerInitContext
                                        .lakeTieringConfig()
                                        .get(ConfigOptions.LAKE_TIERING_AUTO_EXPIRE_SNAPSHOT));
        Catalog catalog = icebergCatalogProvider.get();
        try {
            Table table = catalog.loadTable(toIceberg(info.getLakeTablePath()));
            return new IcebergLakeCommitter(catalog, table, deletionVectors, autoExpire);
        } catch (RuntimeException e) {
            if (catalog instanceof AutoCloseable) {
                IOUtils.closeQuietly((AutoCloseable) catalog, "iceberg-catalog-committer");
            }
            throw new IOException(
                    "Failed to get table " + info.getLakeTablePath() + " in Iceberg.", e);
        }
    }

    @Override
    public SimpleVersionedSerializer<IcebergCommittable> getCommittableSerializer() {
        return new IcebergCommittableSerializer();
    }
}
