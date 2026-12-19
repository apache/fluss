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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.annotation.Internal;

/**
 * A change of a primary key on the KV write path. The write path hands it to the bucket's deletion
 * vectors once its batch is appended to the log.
 */
@Internal
public final class KeyChange {

    private final byte[] key;
    private final long recordOffset;
    private final boolean insert;
    private final long supersededVersionOffset;

    /**
     * @param key the encoded primary key
     * @param recordOffset the offset of the last log record of the change
     * @param insert whether the key had no live version before the change. Then no lake row of the
     *     key is live either: a lake snapshot readable at or before the change has none, or an
     *     earlier pending delete masks it.
     * @param supersededVersionOffset the offset of the version the change supersedes, taken from
     *     the key's old KV value, or -1 for an insert
     */
    public KeyChange(byte[] key, long recordOffset, boolean insert, long supersededVersionOffset) {
        this.key = key;
        this.recordOffset = recordOffset;
        this.insert = insert;
        this.supersededVersionOffset = supersededVersionOffset;
    }

    public byte[] getKey() {
        return key;
    }

    public long getRecordOffset() {
        return recordOffset;
    }

    public boolean isInsert() {
        return insert;
    }

    public long getSupersededVersionOffset() {
        return supersededVersionOffset;
    }
}
