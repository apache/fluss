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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.PublicEvolving;

/**
 * Effect of one mutation after merging. IGNORED means no change was written.
 *
 * @since 1.1
 */
@PublicEvolving
public enum WriteStatus {
    /** A row was created. The old row is null. */
    INSERTED(1),
    /** An existing row was replaced or modified. */
    UPDATED(2),
    /** A row was removed. The new row is null. */
    DELETED(3),
    /** No change was made. Both images represent the same row, or null if absent. */
    IGNORED(4);
    private final int value;

    WriteStatus(int value) {
        this.value = value;
    }

    /** Returns the wire code. */
    public int value() {
        return value;
    }

    /** Decodes a response code, rejecting unknown statuses. */
    @Internal
    public static WriteStatus from(int value) {
        switch (value) {
            case 1:
                return INSERTED;
            case 2:
                return UPDATED;
            case 3:
                return DELETED;
            case 4:
                return IGNORED;
            default:
                throw new IllegalArgumentException("Unknown write status: " + value);
        }
    }
}
