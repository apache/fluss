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

package org.apache.fluss.flink.catalog;

import javax.annotation.Nullable;

/** Classifies a Flink table name at its first dollar sign. */
final class ParsedTableName {
    enum TableType {
        BASE,
        LAKE,
        STREAM,
        CHANGELOG,
        BINLOG,
        BUCKETS,
        INDEXES,
        INDEX
    }

    private final String baseTableName;
    private final TableType tableType;
    @Nullable private final String indexName;

    private ParsedTableName(String baseTableName, TableType tableType, @Nullable String indexName) {
        this.baseTableName = baseTableName;
        this.tableType = tableType;
        this.indexName = indexName;
    }

    static ParsedTableName parse(String tableName) {
        int sep = tableName.indexOf('$');
        if (sep <= 0) {
            return new ParsedTableName(tableName, TableType.BASE, null);
        }
        String base = tableName.substring(0, sep);
        String suffix = tableName.substring(sep);
        if (suffix.startsWith(FlinkCatalog.LAKE_TABLE_SPLITTER)) {
            return new ParsedTableName(base, TableType.LAKE, null);
        }
        if (suffix.equals(FlinkCatalog.INDEXES_TABLE_SUFFIX)) {
            return new ParsedTableName(base, TableType.INDEXES, null);
        }
        int indexStart = FlinkCatalog.INDEX_TABLE_SPLITTER.length();
        if (suffix.startsWith(FlinkCatalog.INDEX_TABLE_SPLITTER)
                && suffix.length() > indexStart
                && suffix.indexOf('$', indexStart) < 0) {
            return new ParsedTableName(base, TableType.INDEX, suffix.substring(indexStart));
        }
        switch (suffix) {
            case FlinkCatalog.CHANGELOG_TABLE_SUFFIX:
                return new ParsedTableName(base, TableType.CHANGELOG, null);
            case FlinkCatalog.BINLOG_TABLE_SUFFIX:
                return new ParsedTableName(base, TableType.BINLOG, null);
            case FlinkCatalog.BUCKETS_TABLE_SUFFIX:
                return new ParsedTableName(base, TableType.BUCKETS, null);
            case FlinkCatalog.STREAM_TABLE_SUFFIX:
                return new ParsedTableName(base, TableType.STREAM, null);
            default:
                return new ParsedTableName(tableName, TableType.BASE, null);
        }
    }

    String getBaseTableName() {
        return baseTableName;
    }

    TableType getTableType() {
        return tableType;
    }

    @Nullable
    String getIndexName() {
        return indexName;
    }

    boolean isVirtualTable() {
        return isIndexVirtualTable()
                || tableType == TableType.CHANGELOG
                || tableType == TableType.BINLOG
                || tableType == TableType.BUCKETS;
    }

    boolean isIndexVirtualTable() {
        return tableType == TableType.INDEXES || tableType == TableType.INDEX;
    }
}
