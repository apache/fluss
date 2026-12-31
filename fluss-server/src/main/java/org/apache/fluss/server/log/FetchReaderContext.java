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

import org.apache.fluss.exception.SchemaNotExistException;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.SchemaInfo;
import org.apache.fluss.row.SchemaMapping;
import org.apache.fluss.rpc.messages.PbPredicate;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.util.Arrays;
import java.util.Objects;
import java.util.stream.IntStream;

/**
 * Field bindings shared by all buckets of one table in a fetch. The reader and predicate may
 * reference different schema versions. Neither selection depends on physical pushdown.
 */
@NotThreadSafe
public final class FetchReaderContext {
    private final int schemaId;
    @Nullable private final int[] fieldIds;
    private final boolean projectionPushdownEnabled;

    private int validatedSchemaId = -1;
    private SchemaInfo readerSchema;
    private int[] readerPositions;
    private SchemaGetter schemas;
    @Nullable private FilterInfo filter;

    /** Creates a logical selection. A null selection binds every field in the reader schema. */
    public FetchReaderContext(
            int schemaId, @Nullable int[] fieldIds, boolean projectionPushdownEnabled) {
        this.schemaId = schemaId;
        this.fieldIds = fieldIds;
        this.projectionPushdownEnabled = projectionPushdownEnabled;
    }

    /** Returns whether to prune the stored columns in the fetch response. */
    public boolean isProjectionPushdownEnabled() {
        return projectionPushdownEnabled;
    }

    void bind(SchemaGetter schemas, @Nullable FilterInfo filter) {
        this.schemas = schemas;
        this.filter = filter;
        validate(schemaId);
    }

    void validateBatch(int batchSchemaId) {
        if (batchSchemaId > validatedSchemaId) {
            validate(batchSchemaId);
        }
    }

    private void validate(int batchSchemaId) {
        int requiredVersion = Math.max(schemaId, batchSchemaId);
        if (filter != null) {
            requiredVersion = Math.max(requiredVersion, filter.getSchemaId());
        }
        SchemaInfo latest = schemas.getLatestSchemaInfo();
        if (latest.getSchemaId() < requiredVersion) {
            latest = schemas.refreshLatestSchemaInfo();
            if (latest.getSchemaId() < requiredVersion) {
                throw new SchemaNotExistException(
                        "Schema " + requiredVersion + " is not available.");
            }
        }
        if (latest.getSchemaId() == validatedSchemaId) {
            return;
        }

        RowType current = latest.getSchema().getRowType();
        if (readerSchema == null) {
            SchemaInfo reader =
                    schemaId == latest.getSchemaId()
                            ? latest
                            : new SchemaInfo(schemas.getSchema(schemaId), schemaId);
            if (projectionPushdownEnabled || fieldIds != null) {
                readerPositions =
                        SchemaMapping.resolveFieldIds(reader.getSchema().getRowType(), fieldIds);
            }
            readerSchema = reader;
        }
        if (schemaId != latest.getSchemaId()) {
            SchemaMapping.validateReaderById(
                    readerSchema.getSchema().getRowType(), current, fieldIds);
        }
        if (filter != null && filter.getSchemaId() != latest.getSchemaId()) {
            RowType filterType =
                    filter.getSchemaId() == schemaId
                            ? readerSchema.getSchema().getRowType()
                            : schemas.getSchema(filter.getSchemaId()).getRowType();
            SchemaMapping.validateReaderById(
                    filterType, current, filterFieldIds(filter.getPbPredicate()).toArray());
        }
        validatedSchemaId = latest.getSchemaId();
    }

    SchemaInfo readerSchema() {
        return readerSchema;
    }

    int[] readerPositions() {
        return readerPositions;
    }

    private static IntStream filterFieldIds(PbPredicate predicate) {
        if (predicate.hasLeaf()) {
            return IntStream.of(predicate.getLeaf().getFieldId());
        }
        return predicate.getCompound().getChildrensList().stream()
                .flatMapToInt(FetchReaderContext::filterFieldIds);
    }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof FetchReaderContext)) {
            return false;
        }
        FetchReaderContext that = (FetchReaderContext) obj;
        return schemaId == that.schemaId
                && Arrays.equals(fieldIds, that.fieldIds)
                && projectionPushdownEnabled == that.projectionPushdownEnabled;
    }

    @Override
    public int hashCode() {
        return Objects.hash(schemaId, Arrays.hashCode(fieldIds), projectionPushdownEnabled);
    }
}
