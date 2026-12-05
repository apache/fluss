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
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KvNamespace;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * A materialized logical mutation for a server-internal KV batch.
 *
 * <p>The caller retains ownership of the row reference. {@link KvTablet#putInternalAsLeader}
 * consumes it synchronously; the caller must not modify or reuse the row during that call.
 */
@Internal
public final class KvMutation {
    final KvNamespace namespace;
    final ChangeType changeType;
    final InternalRow row;

    public KvMutation(KvNamespace namespace, ChangeType changeType, InternalRow row) {
        checkArgument(
                changeType == ChangeType.INSERT
                        || changeType == ChangeType.UPDATE_AFTER
                        || changeType == ChangeType.DELETE,
                "Unsupported internal mutation: %s",
                changeType);
        this.namespace = checkNotNull(namespace);
        this.changeType = changeType;
        this.row = checkNotNull(row);
    }
}
