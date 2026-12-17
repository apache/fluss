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

package org.apache.fluss.flink.source;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import java.util.ArrayList;
import java.util.List;

/** Loads the current index declarations using the single-split metadata reader. */
final class IndexesSource extends SingleSplitMetadataSource {
    private static final long serialVersionUID = 1L;

    IndexesSource(TablePath path, Configuration config, TypeInformation<RowData> type) {
        super("indexes", () -> load(path, config), type);
    }

    private static List<RowData> load(TablePath path, Configuration config) {
        try (Connection connection = ConnectionFactory.createConnection(config)) {
            TableInfo owner = connection.getAdmin().getTableInfo(path).get();
            List<RowData> rows = new ArrayList<>();
            for (Schema.Index index : owner.getSchema().getIndexes()) {
                IndexMetadata metadata =
                        ((FlussConnection) connection)
                                .getMetadataUpdater()
                                .resolveIndexMetadata(
                                        path, owner.getTableId(), index.getIndexName());
                rows.add(toRowData(index, metadata));
            }
            return rows;
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    "Failed to list indexes for " + path,
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    static RowData toRowData(Schema.Index index, IndexMetadata metadata) {
        return GenericRowData.of(
                StringData.fromString(index.getIndexName()),
                StringData.fromString(index.getIndexType().name()),
                new GenericArrayData(
                        index.getColumnNames().stream()
                                .map(StringData::fromString)
                                .toArray(StringData[]::new)),
                StringData.fromString(index.getVisibility().name()),
                metadata.getBucketCount(),
                metadata.getIndexTableId());
    }
}
