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

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.exception.InvalidRequestException;

/**
 * Visibility boundary for reading a table.
 *
 * @since 1.1
 */
@PublicEvolving
public enum ReadMode {
    /** Read data up to the table's high watermark. */
    HIGH_WATERMARK(0),

    /** Also wait for all synchronous secondary indexes to cover the data. */
    SYNC_INDEX_WATERMARK(1);

    private final int value;

    ReadMode(int value) {
        this.value = value;
    }

    /** Returns the wire value for this read mode. */
    public int value() {
        return value;
    }

    /** Returns the read mode for a wire value, rejecting unknown modes. */
    public static ReadMode from(int value) {
        for (ReadMode mode : values()) {
            if (mode.value == value) {
                return mode;
            }
        }
        throw new InvalidRequestException("Unknown read mode " + value + '.');
    }
}
