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

package org.apache.fluss.flink.utils;

import org.apache.fluss.metadata.IndexVisibility;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.table.catalog.TableChange;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for secondary index options in Flink catalog tables. */
class SecondaryIndexOptionsTest {
    @Test
    void testRoundTrip() {
        Map<String, String> options = new HashMap<>();
        options.put("secondary-index.z.columns", "b, a");
        options.put("secondary-index.z.visibility", "async");
        options.put("secondary-index.z.bucket.num", "32");
        options.put("secondary-index.a.columns", "[\"b\",\"a\"]");
        options.put("secondary-index.special.columns", "[\"a,b\"]");
        Schema schema = parse(options);
        assertThat(options).isEmpty();
        assertThat(schema.getIndexes())
                .extracting(Schema.Index::getIndexName)
                .containsExactly("a", "special", "z");
        Schema.Index first = schema.getIndexes().get(0);
        assertThat(first.getColumnNames()).containsExactly("b", "a");
        assertThat(first.getVisibility()).isEqualTo(IndexVisibility.SYNC);
        assertThat(first.getBucketCount()).isNull();
        SecondaryIndexOptions.write(schema, options);
        assertThat(options)
                .containsEntry("secondary-index.z.columns", "b,a")
                .containsEntry("secondary-index.z.visibility", "async")
                .containsEntry("secondary-index.z.bucket.num", "32")
                .containsEntry("secondary-index.special.columns", "[\"a,b\"]")
                .doesNotContainKey("secondary-index.a.bucket.num");
        assertThat(parse(options)).isEqualTo(schema);
    }

    private static Schema parse(Map<String, String> options) {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("a,b", DataTypes.INT())
                        .primaryKey("a");
        SecondaryIndexOptions.extract(options, builder);
        return builder.build();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "a,", "[]", "[1]", "[null]", "[", "[\"a\"] true"})
    void testInvalidColumns(String value) {
        Map<String, String> options = new HashMap<>();
        options.put("secondary-index.idx.columns", value);
        assertThatThrownBy(() -> parse(options))
                .isInstanceOf(CatalogException.class)
                .hasMessageContaining("secondary-index.idx.columns");
    }

    @ParameterizedTest
    @ValueSource(strings = {"visibility", "bucket.num", "unknown"})
    void testInvalidOption(String field) {
        Map<String, String> options = new HashMap<>();
        options.put("secondary-index.idx.columns", "b");
        options.put("secondary-index.idx." + field, "invalid");
        assertThatThrownBy(() -> parse(options))
                .isInstanceOf(CatalogException.class)
                .hasMessageContaining("secondary-index.idx." + field);
    }

    @Test
    void testMissingColumns() {
        Map<String, String> options = new HashMap<>();
        options.put("secondary-index.idx.visibility", "sync");
        assertThatThrownBy(() -> parse(options))
                .isInstanceOf(CatalogException.class)
                .hasMessageContaining("secondary-index.idx.columns");
    }

    @Test
    void testAlterOptions() {
        String key = "secondary-index.idx.columns";
        assertThatThrownBy(() -> FlinkConversions.toFlussTableChanges(TableChange.set(key, "a")))
                .isInstanceOf(CatalogException.class)
                .hasMessageContaining(key);
        assertThatThrownBy(() -> FlinkConversions.toFlussTableChanges(TableChange.reset(key)))
                .isInstanceOf(CatalogException.class)
                .hasMessageContaining(key);
    }
}
