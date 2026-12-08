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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.entity.ResultForBucket;
import org.apache.fluss.rpc.messages.NotifyLeaderAndIsrRequest;
import org.apache.fluss.rpc.protocol.ApiError;

import javax.annotation.Nullable;

/** The result of {@link NotifyLeaderAndIsrRequest} for one bucket. */
public class NotifyLeaderAndIsrResultForBucket extends ResultForBucket {

    private final @Nullable Long frozenLogEndOffset;
    private final boolean hasUnloggedBase;

    public NotifyLeaderAndIsrResultForBucket(TableBucket tableBucket) {
        this(tableBucket, null, false);
    }

    /** Creates a result with the frozen leader's log boundary when its log covers all data. */
    public NotifyLeaderAndIsrResultForBucket(
            TableBucket tableBucket, @Nullable Long frozenLogEndOffset, boolean hasUnloggedBase) {
        super(tableBucket);
        this.frozenLogEndOffset = frozenLogEndOffset;
        this.hasUnloggedBase = hasUnloggedBase;
    }

    public NotifyLeaderAndIsrResultForBucket(TableBucket tableBucket, ApiError error) {
        super(tableBucket, error);
        this.frozenLogEndOffset = null;
        this.hasUnloggedBase = false;
    }

    /** Returns the exclusive frozen log boundary, or null if unavailable. */
    public @Nullable Long getFrozenLogEndOffset() {
        return frozenLogEndOffset;
    }

    /** Whether a base snapshot contains data that cannot be covered by the log boundary. */
    public boolean hasUnloggedBase() {
        return hasUnloggedBase;
    }
}
