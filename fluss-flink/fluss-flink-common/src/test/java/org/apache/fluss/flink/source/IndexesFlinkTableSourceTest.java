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

import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.table.data.RowData;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class IndexesFlinkTableSourceTest {
    @Test
    void testIndexDescription() {
        Schema.Index index =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .index("indexes", "v")
                        .build()
                        .getIndexes()
                        .get(0);
        RowData row =
                IndexesSource.toRowData(
                        index, new IndexMetadata(22, 1, TablePath.of("db", "t"), "indexes", 4));
        assertThat(row.getString(0).toString()).isEqualTo("indexes");
        assertThat(row.getString(1).toString()).isEqualTo("SECONDARY");
        assertThat(row.getArray(2).getString(0).toString()).isEqualTo("v");
        assertThat(row.getString(3).toString()).isEqualTo(index.getVisibility().name());
        assertThat(row.getInt(4)).isEqualTo(4);
        assertThat(row.getLong(5)).isEqualTo(22);
    }
}
