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

package org.apache.fluss.rpc.protocol;

import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.PbFetchLogReqForTable;

/** Selects one projection representation for the negotiated FetchLog version. */
public final class FetchLogRequestCompat {
    private FetchLogRequestCompat() {}

    /**
     * Finalizes a single-use fetch request before serialization. From v3, remove positions in place
     * before {@code totalSize()} caches the encoded sizes. Only downgrades require a copy.
     */
    public static FetchLogRequest forVersion(FetchLogRequest request, short version) {
        if (version >= ApiKeys.FETCH_LOG_FIELD_ID_VERSION) {
            for (int i = 0; i < request.getTablesReqsCount(); i++) {
                PbFetchLogReqForTable table = request.getTablesReqAt(i);
                if (table.hasReaderSchemaId()) {
                    table.clearProjectedFields();
                }
            }
            return request;
        }

        if (request.getTablesReqsList().stream()
                .noneMatch(
                        table ->
                                table.hasReaderSchemaId()
                                        || (version == 0
                                                && table.getVariantFieldProjectionsCount() > 0))) {
            return request;
        }
        FetchLogRequest compatible = new FetchLogRequest().copyFrom(request);
        for (PbFetchLogReqForTable table : compatible.getTablesReqsList()) {
            if (table.hasReaderSchemaId()) {
                if (table.isProjectionPushdownEnabled() && table.getProjectedFieldsCount() == 0) {
                    throw new UnsupportedVersionException(
                            "Empty projection pushdown requires FETCH_LOG version "
                                    + ApiKeys.FETCH_LOG_FIELD_ID_VERSION
                                    + " or newer.");
                }
                table.clearReaderSchemaId().clearProjection();
            }
            if (version == 0) {
                table.clearVariantFieldProjections();
            }
        }
        return compatible;
    }
}
