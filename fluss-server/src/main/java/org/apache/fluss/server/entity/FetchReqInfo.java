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

package org.apache.fluss.server.entity;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.server.log.FetchReaderContext;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** The structure of fetch data. */
@Internal
public final class FetchReqInfo {
    private final long tableId;
    private final long fetchOffset;
    @Nullable private final int[] projectFields;
    private final Map<Integer, List<String>> variantFields;
    @Nullable private final FetchReaderContext reader;

    private int maxBytes;

    public FetchReqInfo(long tableId, long fetchOffset, int maxBytes) {
        this(tableId, fetchOffset, maxBytes, null, Collections.emptyMap(), null);
    }

    public FetchReqInfo(
            long tableId,
            long fetchOffset,
            int maxBytes,
            @Nullable int[] projectFields,
            Map<Integer, List<String>> variantFields,
            @Nullable FetchReaderContext reader) {
        this.tableId = tableId;
        this.fetchOffset = fetchOffset;
        this.maxBytes = maxBytes;
        this.projectFields = projectFields;
        this.variantFields = variantFields;
        this.reader = reader;
    }

    public long getTableId() {
        return tableId;
    }

    public long getFetchOffset() {
        return fetchOffset;
    }

    public void setFetchMaxBytes(int maxBytes) {
        this.maxBytes = maxBytes;
    }

    public int getMaxBytes() {
        return maxBytes;
    }

    @Nullable
    public int[] getProjectFields() {
        return projectFields;
    }

    /** Returns the logical field selection, absent for legacy positional fetches. */
    @Nullable
    public FetchReaderContext getReader() {
        return reader;
    }

    /** Returns whether the server should project the physical batches. */
    public boolean isProjectionPushdownEnabled() {
        return reader == null ? projectFields != null : reader.isProjectionPushdownEnabled();
    }

    /** Returns optional Variant field hints indexed by table column. */
    public Map<Integer, List<String>> getVariantFields() {
        return variantFields;
    }

    @Override
    public String toString() {
        return "FetchData{"
                + "tableId="
                + tableId
                + ", fetchOffset="
                + fetchOffset
                + ", maxBytes ="
                + maxBytes
                + ", projectionFields="
                + Arrays.toString(projectFields)
                + ", variantFields="
                + variantFields
                + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        FetchReqInfo fetchReqInfo = (FetchReqInfo) o;
        if (tableId != fetchReqInfo.tableId) {
            return false;
        }

        if (!Arrays.equals(projectFields, fetchReqInfo.projectFields)) {
            return false;
        }

        return fetchOffset == fetchReqInfo.fetchOffset
                && maxBytes == fetchReqInfo.maxBytes
                && Objects.equals(reader, fetchReqInfo.reader)
                && variantFields.equals(fetchReqInfo.variantFields);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                tableId,
                fetchOffset,
                maxBytes,
                Arrays.hashCode(projectFields),
                variantFields,
                reader);
    }
}
