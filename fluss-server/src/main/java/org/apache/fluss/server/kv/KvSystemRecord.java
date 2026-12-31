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
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KvNamespace;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/**
 * A server-owned system state change committed with a DATA batch.
 *
 * <p>The row uses the namespace's full schema, including for deletes: primary keys retain their
 * schema positions and other fields may be null. The row and its buffers are borrowed until the
 * synchronous write returns; WAL and prewrite encoders own the resulting bytes.
 */
@Internal
public final class KvSystemRecord {
    final KvNamespace namespace;
    final boolean delete;
    final InternalRow row;

    private KvSystemRecord(KvNamespace namespace, boolean delete, InternalRow row) {
        checkArgument(namespace != KvNamespace.DATA, "System records cannot use DATA namespace");
        this.namespace = checkNotNull(namespace, "namespace must not be null");
        this.delete = delete;
        this.row = checkNotNull(row, "row must not be null");
    }

    /** Borrows a full logical system row to upsert. */
    public static KvSystemRecord upsert(KvNamespace namespace, InternalRow row) {
        return new KvSystemRecord(namespace, false, row);
    }

    /** Borrows a full-width logical system row whose primary key identifies the deleted state. */
    public static KvSystemRecord delete(KvNamespace namespace, InternalRow row) {
        return new KvSystemRecord(namespace, true, row);
    }
}
