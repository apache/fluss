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

package org.apache.fluss.record;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.row.BinaryRow;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;

/**
 * A kv record consisting of a key and a nullable {@link BinaryRow}.
 *
 * @since 0.1
 */
@PublicEvolving
public interface KvRecord {

    /**
     * Get the key of the kv record.
     *
     * @return the key of the kv record.
     */
    ByteBuffer getKey();

    /**
     * Get the row of the kv record. Delete records carry no row ({@code null}); upsert and retract
     * records carry a non-null row.
     *
     * @return the row of the kv record, or {@code null} for deletes
     */
    @Nullable
    BinaryRow getRow();

    /**
     * Get the size in bytes of this record.
     *
     * @return the size of the record in bytes
     */
    int getSizeInBytes();

    /**
     * Get the mutation type of this record. Records without an explicit mutation type infer it from
     * the row: {@link MutationType#UPSERT} for a non-null row, {@link MutationType#DELETE} for a
     * null row.
     *
     * @return the mutation type of this record
     */
    @Internal
    MutationType getMutationType();
}
