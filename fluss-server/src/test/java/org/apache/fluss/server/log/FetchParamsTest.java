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

package org.apache.fluss.server.log;

import org.apache.fluss.exception.InvalidColumnProjectionException;
import org.apache.fluss.exception.SchemaChangeException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.record.FileLogProjection;
import org.apache.fluss.record.ProjectionPushdownCache;
import org.apache.fluss.record.TestData;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.rpc.messages.PbPredicate;
import org.apache.fluss.rpc.util.PredicateMessageUtils;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link org.apache.fluss.server.log.FetchParams}. */
class FetchParamsTest {

    @Test
    void testSetCurrentFetch() {
        FetchParams fetchParams = new FetchParamsBuilder(1, 100).build();
        ProjectionPushdownCache projectionCache = new ProjectionPushdownCache();
        fetchParams.setCurrentFetch(
                new FetchReqInfo(1L, 20L, 1024),
                1024,
                new TestingSchemaGetter(new SchemaInfo(TestData.DATA1_SCHEMA, (short) 1)),
                DEFAULT_COMPRESSION,
                projectionCache);
        assertThat(fetchParams.fetchOffset()).isEqualTo(20L);
        assertThat(fetchParams.maxFetchBytes()).isEqualTo(1024);
        assertThat(fetchParams.projection()).isNull();

        fetchParams.setCurrentFetch(
                new FetchReqInfo(2L, 30L, 512, new int[] {0, 2}, Collections.emptyMap(), null),
                512,
                new TestingSchemaGetter(new SchemaInfo(TestData.DATA2_SCHEMA, (short) 1)),
                DEFAULT_COMPRESSION,
                projectionCache);
        assertThat(fetchParams.fetchOffset()).isEqualTo(30L);
        assertThat(fetchParams.maxFetchBytes()).isEqualTo(512);
        assertThat(fetchParams.projection()).isNotNull();

        FileLogProjection prevProjection = fetchParams.projection();

        fetchParams.setCurrentFetch(
                new FetchReqInfo(1L, 40L, 256),
                256,
                new TestingSchemaGetter(new SchemaInfo(TestData.DATA1_SCHEMA, (short) 1)),
                DEFAULT_COMPRESSION,
                projectionCache);
        assertThat(fetchParams.projection()).isNull();

        fetchParams.setCurrentFetch(
                new FetchReqInfo(2L, 30L, 512, new int[] {0, 2}, Collections.emptyMap(), null),
                512,
                new TestingSchemaGetter(new SchemaInfo(TestData.DATA2_SCHEMA, (short) 1)),
                DEFAULT_COMPRESSION,
                projectionCache);
        // the FileLogProjection should be cached
        assertThat(fetchParams.projection()).isNotNull().isSameAs(prevProjection);
    }

    @Test
    void testReaderChecksFilterOnlyFieldBeforePruningNewBatch() {
        Schema initial = TestData.DATA1_SCHEMA;
        TestingSchemaGetter getter = new TestingSchemaGetter(1, initial);
        RowType row = initial.getRowType();
        PredicateBuilder predicates = new PredicateBuilder(row);
        FilterInfo filter =
                new FilterInfo(
                        PredicateMessageUtils.toPbPredicate(
                                PredicateBuilder.and(predicates.isNull(1), predicates.isNotNull(0)),
                                row),
                        1);
        FetchReaderContext reader = new FetchReaderContext(1, new int[0], false);
        reader.bind(getter, filter);

        Schema evolved =
                Schema.newBuilder()
                        .fromColumns(
                                Arrays.asList(
                                        initial.getColumns().get(0),
                                        new Schema.Column("b", DataTypes.STRING(), null, 42)))
                        .build();
        getter.updateLatestSchemaInfo(new SchemaInfo(evolved, 2));
        assertThatThrownBy(() -> reader.validateBatch(2))
                .isInstanceOf(SchemaChangeException.class)
                .hasMessageContaining("required field 'b'");
        // A new reader's projection cannot mask a predicate still bound to the original b.
        FetchReaderContext currentReader = new FetchReaderContext(2, new int[0], true);
        assertThatThrownBy(() -> currentReader.bind(getter, filter))
                .isInstanceOf(SchemaChangeException.class)
                .hasMessageContaining("required field 'b'");
    }

    @Test
    void testReaderRevalidatesDelayedFetchWithoutProjectionPushdown() {
        TestingSchemaGetter getter = new TestingSchemaGetter(1, TestData.DATA1_SCHEMA);
        FetchReaderContext reader = new FetchReaderContext(1, null, false);
        FetchReqInfo request = new FetchReqInfo(1L, 0, 1024, null, Collections.emptyMap(), reader);
        FetchParams params = new FetchParamsBuilder(-1, 1024).build();
        params.setCurrentFetch(request, 1024, getter, DEFAULT_COMPRESSION, null);
        assertThat(params.projection()).isNull();
        assertThat(reader.readerSchema()).isSameAs(getter.getLatestSchemaInfo());
        assertThat(reader.readerPositions()).isNull();

        Schema dropped = Schema.newBuilder().column("a", DataTypes.INT()).build();
        getter.updateLatestSchemaInfo(new SchemaInfo(dropped, 2));
        assertThatThrownBy(
                        () ->
                                params.setCurrentFetch(
                                        request, 1024, getter, DEFAULT_COMPRESSION, null))
                .isInstanceOf(SchemaChangeException.class)
                .hasMessageContaining("required field 'b'");
        new FetchReaderContext(1, new int[0], false).bind(getter, null);
        assertThatThrownBy(
                        () -> new FetchReaderContext(1, new int[] {42}, false).bind(getter, null))
                .isInstanceOf(InvalidColumnProjectionException.class);
    }

    @Test
    void testBuilderDefaultsToLeaderOnly() {
        FetchParams fetchParams = new FetchParamsBuilder(-1, 100).build();
        assertThat(fetchParams.fetchOnlyLeader()).isTrue();

        FetchParams overrideFetchParams =
                new FetchParamsBuilder(-1, 100).withFetchOnlyLeader(false).build();
        assertThat(overrideFetchParams.fetchOnlyLeader()).isFalse();
    }

    @Test
    void testBuilderPropagatesFilterInfo() {
        PbPredicate pbPredicate = new PbPredicate();
        FilterInfo filterInfo = new FilterInfo(pbPredicate, 42);

        FetchParams fetchParams =
                new FetchParamsBuilder(-1, 100)
                        .withTableFilterInfoMap(Collections.singletonMap(1L, filterInfo))
                        .build();

        assertThat(fetchParams.getFilterInfo(1L)).isEqualTo(filterInfo);
        assertThat(fetchParams.getFilterInfo(999L)).isNull();
    }

    @Test
    void testBuilderWithoutFilterInfo() {
        FetchParams fetchParams = new FetchParamsBuilder(-1, 100).build();
        assertThat(fetchParams.getFilterInfo(1L)).isNull();
    }
}
