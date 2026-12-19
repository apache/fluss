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
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.TableNotExistException;
import org.apache.fluss.flink.utils.FlinkConversions;
import org.apache.fluss.flink.utils.PushdownUtils;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.encode.CompactedRowEncoder;

import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLimitPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/** Bounded inspection of one physical secondary index. */
public final class IndexFlinkTableSource
        implements ScanTableSource,
                SupportsProjectionPushDown,
                SupportsFilterPushDown,
                SupportsLimitPushDown {
    private final Configuration config;
    private final TableInfo owner;
    private final IndexTableInfo index;
    private final RowType output;
    private final int[] dataProjection;
    private int[] projection;
    @Nullable private byte[] encodedLookupRow;
    private boolean hasRemainingFilters;
    private long limit = -1;

    /** Validates the catalog schema against the physical index at planning time. */
    public IndexFlinkTableSource(
            Configuration config, TableInfo owner, IndexTableInfo index, RowType output) {
        this.config = config;
        this.owner = owner;
        this.index = index;
        this.output = output;
        this.dataProjection = dataProjection(owner, index);
        this.projection = dataProjection;
        if (!FlinkConversions.toFlinkRowType(index.getRowType().project(dataProjection))
                .copy(output.isNullable())
                .equals(output)) {
            throw new ValidationException("Index schema changed for " + index.getIndexName());
        }
    }

    /** Resolves a declared index through its owner, never through a physical table name. */
    public static IndexTableInfo resolve(Connection connection, TableInfo owner, String name) {
        Schema.Index declaration =
                owner.getSchema().getIndexes().stream()
                        .filter(candidate -> name.equals(candidate.getIndexName()))
                        .findFirst()
                        .orElseThrow(() -> new TableNotExistException("Unknown index " + name));
        IndexMetadata metadata =
                ((FlussConnection) connection)
                        .getMetadataUpdater()
                        .resolveIndexMetadata(owner.getTablePath(), owner.getTableId(), name);
        return IndexTableInfo.derive(
                owner,
                declaration,
                metadata.getIndexTableId(),
                metadata.getBucketCount(),
                Collections.emptyMap(),
                null);
    }

    /** Maps visible fields to physical columns, excluding the internal partition identity. */
    public static int[] dataProjection(TableInfo owner, IndexTableInfo index) {
        List<String> names = index.getRowType().getFieldNames();
        return IntStream.range(0, names.size())
                .filter(
                        field ->
                                !owner.isPartitioned()
                                        || !names.get(field)
                                                .equals(IndexTableInfo.PARTITION_ID_COLUMN_NAME))
                .toArray();
    }

    @Override
    public boolean supportsNestedProjection() {
        return false;
    }

    @Override
    public void applyProjection(int[][] fields, DataType producedDataType) {
        projection = Arrays.stream(fields).mapToInt(field -> dataProjection[field[0]]).toArray();
    }

    @Override
    public Result applyFilters(List<ResolvedExpression> filters) {
        encodedLookupRow = null;
        hasRemainingFilters = !filters.isEmpty();
        Map<Integer, LogicalType> types = new HashMap<>();
        Map<Integer, Integer> keyPositions = new HashMap<>();
        for (String column : index.getBucketKeys()) {
            int field = output.getFieldIndex(column);
            keyPositions.put(field, keyPositions.size());
            types.put(field, output.getTypeAt(field));
        }
        List<ResolvedExpression> accepted = new ArrayList<>();
        List<ResolvedExpression> remaining = new ArrayList<>();
        List<ResolvedExpression> candidates = new ArrayList<>();
        for (ResolvedExpression filter : filters) {
            (containsNullLiteral(filter) ? remaining : candidates).add(filter);
        }
        List<PushdownUtils.FieldEqual> matches =
                PushdownUtils.extractFieldEquals(
                        candidates,
                        types,
                        accepted,
                        remaining,
                        PushdownUtils.ValueConversion.FLUSS_INTERNAL_VALUE);
        if (matches.size() == types.size()) {
            Object[] values = new Object[types.size()];
            for (PushdownUtils.FieldEqual match : matches) {
                int keyPos = keyPositions.get(match.fieldIndex);
                if (values[keyPos] != null) {
                    return Result.of(Collections.emptyList(), filters);
                }
                Object value = match.equalValue;
                if (value instanceof Decimal) {
                    DecimalType targetType = (DecimalType) types.get(match.fieldIndex);
                    BigDecimal bd = ((Decimal) value).toBigDecimal();
                    Decimal converted =
                            Decimal.fromBigDecimal(
                                    bd, targetType.getPrecision(), targetType.getScale());
                    if (converted == null || converted.toBigDecimal().compareTo(bd) != 0) {
                        return Result.of(Collections.emptyList(), filters);
                    }
                    value = converted;
                }
                values[keyPos] = value;
            }
            encodedLookupRow = encodeLookupRow(GenericRow.of(values));
            hasRemainingFilters = !remaining.isEmpty();
            return Result.of(accepted, remaining);
        }
        return Result.of(Collections.emptyList(), filters);
    }

    private static boolean containsNullLiteral(ResolvedExpression expression) {
        if (expression instanceof ValueLiteralExpression) {
            return ((ValueLiteralExpression) expression).isNull();
        }
        return expression.getResolvedChildren().stream()
                .anyMatch(IndexFlinkTableSource::containsNullLiteral);
    }

    private byte[] encodeLookupRow(GenericRow lookupRow) {
        try (CompactedRowEncoder encoder =
                new CompactedRowEncoder(IndexSource.lookupKeyTypes(index))) {
            encoder.startNewRow();
            for (int pos = 0; pos < lookupRow.getFieldCount(); pos++) {
                encoder.encodeField(pos, lookupRow.getField(pos));
            }
            CompactedRow row = encoder.finishRow();
            byte[] bytes = new byte[row.getSizeInBytes()];
            row.copyTo(bytes, 0);
            return bytes;
        } catch (Exception e) {
            throw new FlussRuntimeException("Cannot encode index lookup prefix", e);
        }
    }

    @Override
    public void applyLimit(long limit) {
        this.limit = limit;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
        return SourceProvider.of(createSource(context));
    }

    IndexSource createSource() {
        return createSource(null);
    }

    private IndexSource createSource(@Nullable ScanContext context) {
        RowType type = FlinkConversions.toFlinkRowType(index.getRowType().project(projection));
        return new IndexSource(
                config,
                index,
                projection,
                encodedLookupRow,
                limit == 0
                                || (limit > 0
                                        && limit <= PushdownUtils.MAX_LIMIT_PUSHDOWN
                                        && encodedLookupRow == null
                                        && !hasRemainingFilters)
                        ? limit
                        : -1,
                context == null ? InternalTypeInfo.of(type) : context.createTypeInformation(type));
    }

    @Override
    public IndexFlinkTableSource copy() {
        IndexFlinkTableSource copy = new IndexFlinkTableSource(config, owner, index, output);
        copy.projection = projection;
        copy.encodedLookupRow = encodedLookupRow;
        copy.hasRemainingFilters = hasRemainingFilters;
        copy.limit = limit;
        return copy;
    }

    @Override
    public String asSummaryString() {
        return "Fluss Index Table Source";
    }
}
