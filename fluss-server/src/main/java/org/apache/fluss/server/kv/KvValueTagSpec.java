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

package org.apache.fluss.server.kv;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.row.BinaryRow;

import io.github.fluss_contrib.rocksdb.AbstractCompactionFilterFactory;

import javax.annotation.Nullable;

import java.util.function.ToLongFunction;

import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * Tag extraction for tagged values, with optional read visibility and RocksDB compaction filters.
 * For example, TTL-like tags need not filter reads.
 */
@Internal
public final class KvValueTagSpec {
    private final ToLongFunction<BinaryRow> tagProvider;
    @Nullable private final KvVisibilityFilter visibilityFilter;
    @Nullable private final AbstractCompactionFilterFactory<?> compactionFilterFactory;

    public KvValueTagSpec(
            ToLongFunction<BinaryRow> tagProvider,
            @Nullable KvVisibilityFilter visibilityFilter,
            @Nullable AbstractCompactionFilterFactory<?> compactionFilterFactory) {
        this.tagProvider = checkNotNull(tagProvider);
        this.visibilityFilter = visibilityFilter;
        this.compactionFilterFactory = compactionFilterFactory;
    }

    public ToLongFunction<BinaryRow> getTagProvider() {
        return tagProvider;
    }

    @Nullable
    public KvVisibilityFilter getVisibilityFilter() {
        return visibilityFilter;
    }

    @Nullable
    public AbstractCompactionFilterFactory<?> getCompactionFilterFactory() {
        return compactionFilterFactory;
    }
}
