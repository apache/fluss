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

import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.types.logical.RowType;

/** Bounded metadata scan of a table's secondary indexes. */
public final class IndexesFlinkTableSource implements ScanTableSource {
    private final TablePath path;
    private final Configuration config;
    private final RowType output;

    /** Creates a metadata source for the given owner. */
    public IndexesFlinkTableSource(TablePath path, Configuration config, RowType output) {
        this.path = path;
        this.config = config;
        this.output = output;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
        return SourceProvider.of(
                new IndexesSource(path, config, context.createTypeInformation(output)));
    }

    @Override
    public IndexesFlinkTableSource copy() {
        return new IndexesFlinkTableSource(path, config, output);
    }

    @Override
    public String asSummaryString() {
        return "Fluss Indexes Table Source";
    }
}
