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

package org.apache.fluss.row.encode;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.types.DataTypes;

import javax.annotation.Nullable;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** Fixed server-internal KV namespaces. IDs are persisted in keys and WAL records. */
@Internal
public enum KvNamespace {
    DATA((byte) 0, null),
    /** Source bucket's applied exclusive end offset, not a target bucket WAL offset. */
    INDEX_PROGRESS(
            (byte) 1,
            Schema.newBuilder()
                    .column("source_bucket_id", DataTypes.INT().copy(false))
                    .column("source_offset", DataTypes.BIGINT().copy(false))
                    .primaryKey("source_bucket_id")
                    .build());

    private final byte id;
    @Nullable private final Schema schema;

    KvNamespace(byte id, @Nullable Schema schema) {
        this.id = id;
        this.schema = schema;
    }

    public byte id() {
        return id;
    }

    /** Fixed system schema identity; DATA uses the batch schema identity. */
    public short schemaId() {
        checkArgument(schema != null, "DATA uses the batch schema");
        return 0;
    }

    /** Resolves the fixed system schema independently of the DATA schema. */
    public Schema schema(short schemaId) {
        checkArgument(schema != null, "DATA uses the batch schema");
        checkArgument(schemaId == 0, "Unknown %s schema id: %s", this, schemaId);
        return schema;
    }

    public static KvNamespace fromId(byte id) {
        if (id == 0) {
            return DATA;
        } else if (id == 1) {
            return INDEX_PROGRESS;
        }
        throw new IllegalArgumentException("Unknown KV namespace: " + id);
    }
}
