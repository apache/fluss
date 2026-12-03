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
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DataTypes;

/** Fixed server-internal KV namespaces. IDs are persisted in keys and WAL records. */
@Internal
public enum KvNamespace {
    DATA((byte) 0),
    /**
     * The exclusive end offset in a source bucket that has been applied to this target bucket. This
     * is a source-log position, not an offset in the target bucket's WAL.
     */
    INDEX_PROGRESS((byte) 1);

    private static final Schema INDEX_PROGRESS_SCHEMA =
            Schema.newBuilder()
                    .column("source_bucket_id", DataTypes.INT().copy(false))
                    .column("source_offset", DataTypes.BIGINT().copy(false))
                    .primaryKey("source_bucket_id")
                    .build();
    private static final DataType[] INDEX_PROGRESS_TYPES =
            INDEX_PROGRESS_SCHEMA.getRowType().getChildren().toArray(new DataType[0]);
    private final byte id;

    public DataType[] fieldTypes() {
        if (this == DATA) {
            throw new IllegalArgumentException("DATA uses the batch schema");
        }
        return INDEX_PROGRESS_TYPES;
    }

    KvNamespace(byte id) {
        this.id = id;
    }

    public byte id() {
        return id;
    }

    /** Fixed schema identity in system KV value headers; DATA uses the batch schema identity. */
    public short schemaId() {
        if (this == DATA) {
            throw new IllegalArgumentException("DATA uses the batch schema");
        }
        return 0;
    }

    public Schema schema() {
        if (this == DATA) {
            throw new IllegalArgumentException("DATA uses the batch schema");
        }
        return INDEX_PROGRESS_SCHEMA;
    }

    public static KvNamespace fromId(byte id) {
        switch (id) {
            case 0:
                return DATA;
            case 1:
                return INDEX_PROGRESS;
            default:
                throw new IllegalArgumentException("Unknown KV namespace: " + id);
        }
    }
}
