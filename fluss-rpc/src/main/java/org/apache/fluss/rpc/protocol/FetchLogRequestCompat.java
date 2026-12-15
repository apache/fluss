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

import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.PbFetchLogReqForTable;

/** Adapts optional Variant field hints to the negotiated FetchLog version. */
public final class FetchLogRequestCompat {
    private FetchLogRequestCompat() {}

    /**
     * Drops field hints for v0 peers. The original request is retained for retries against a
     * different peer; ordinary column projection and filtering remain enabled.
     */
    public static FetchLogRequest forVersion(FetchLogRequest request, short version) {
        if (version >= 1
                || request.getTablesReqsList().stream()
                        .allMatch(table -> table.getVariantFieldProjectionsCount() == 0)) {
            return request;
        }
        FetchLogRequest compatible = new FetchLogRequest().copyFrom(request);
        for (PbFetchLogReqForTable table : compatible.getTablesReqsList()) {
            table.clearVariantFieldProjections();
        }
        return compatible;
    }
}
