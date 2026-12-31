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

import org.apache.fluss.flink.catalog.ParsedTableName.TableType;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests routing at the first dollar sign. */
class ParsedTableNameTest {
    @ParameterizedTest
    @CsvSource({
        "orders$index$buckets, INDEX, buckets, true, true",
        "orders$index$changelog, INDEX, changelog, true, true",
        "orders$index$binlog, INDEX, binlog, true, true",
        "orders$index$lake, INDEX, lake, true, true",
        "orders$index$indexes, INDEX, indexes, true, true",
        "orders$index$stream, INDEX, stream, true, true",
        "orders$lake$buckets, LAKE, , false, false",
        "orders$lake$indexes, LAKE, , false, false",
        "orders$lake$index$foo, LAKE, , false, false",
        "orders$indexes, INDEXES, , true, true",
        "orders$buckets, BUCKETS, , true, false",
        "orders$changelog, CHANGELOG, , true, false",
        "orders$binlog, BINLOG, , true, false",
        "orders$stream, STREAM, , false, false",
        "orders, BASE, , false, false",
        "$stream, BASE, , false, false",
        "orders$index$, BASE, , false, false",
        "orders$index$a$buckets, BASE, , false, false"
    })
    void testParse(
            String name, TableType type, String index, boolean virtual, boolean indexVirtual) {
        ParsedTableName parsed = ParsedTableName.parse(name);
        assertThat(parsed.getTableType()).isEqualTo(type);
        assertThat(parsed.getBaseTableName()).isEqualTo(type == TableType.BASE ? name : "orders");
        assertThat(parsed.getIndexName()).isEqualTo(index);
        assertThat(parsed.isVirtualTable()).isEqualTo(virtual);
        assertThat(parsed.isIndexVirtualTable()).isEqualTo(indexVirtual);
    }
}
