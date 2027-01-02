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

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.rpc.protocol.FetchLogReadPreference;
import org.apache.fluss.rpc.protocol.ReadMode;

import javax.annotation.Nullable;

import java.util.Map;

import static org.apache.fluss.server.log.FetchParams.DEFAULT_LINGER_MS;
import static org.apache.fluss.server.log.FetchParams.DEFAULT_MAX_WAIT_MS;
import static org.apache.fluss.server.log.FetchParams.DEFAULT_MIN_FETCH_BYTES;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Builder of FetchParams. */
public final class FetchParamsBuilder {
    private final int replicaId;
    private ReadMode readMode = ReadMode.HIGH_WATERMARK;
    private boolean fetchOnlyLeader = true;
    private final int maxFetchBytes;
    @Nullable private Map<Long, FilterInfo> tableFilterInfoMap;
    private int minFetchBytes;
    private long maxWaitMs;
    private FetchLogReadPreference readPreference = FetchLogReadPreference.LOCAL_FIRST;
    private long lingerMs = DEFAULT_LINGER_MS;

    public FetchParamsBuilder(int replicaId, int maxFetchBytes) {
        this.replicaId = replicaId;
        this.maxFetchBytes = maxFetchBytes;
        this.minFetchBytes = DEFAULT_MIN_FETCH_BYTES;
        this.maxWaitMs = DEFAULT_MAX_WAIT_MS;
    }

    @VisibleForTesting
    public FetchParamsBuilder withFetchOnlyLeader(boolean fetchOnlyLeader) {
        this.fetchOnlyLeader = fetchOnlyLeader;
        return this;
    }

    public FetchParamsBuilder withTableFilterInfoMap(Map<Long, FilterInfo> tableFilterInfoMap) {
        this.tableFilterInfoMap = tableFilterInfoMap;
        return this;
    }

    public FetchParamsBuilder withMinFetchBytes(int minFetchBytes) {
        this.minFetchBytes = minFetchBytes;
        return this;
    }

    public FetchParamsBuilder withMaxWaitMs(long maxWaitMs) {
        this.maxWaitMs = maxWaitMs;
        return this;
    }

    public FetchParamsBuilder withReadPreference(FetchLogReadPreference readPreference) {
        this.readPreference = readPreference;
        return this;
    }

    public FetchParamsBuilder withReadMode(ReadMode readMode) {
        this.readMode = readMode;
        return this;
    }

    public FetchParamsBuilder withLingerMs(long lingerMs) {
        checkArgument(lingerMs >= 0L, "lingerMs must be >= 0, but was %s", lingerMs);
        this.lingerMs = lingerMs;
        return this;
    }

    public FetchParams build() {
        return new FetchParams(
                replicaId,
                fetchOnlyLeader,
                maxFetchBytes,
                minFetchBytes,
                maxWaitMs,
                tableFilterInfoMap,
                readPreference,
                readMode,
                lingerMs);
    }
}
