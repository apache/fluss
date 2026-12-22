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
import org.apache.fluss.exception.InvalidRequestException;

/**
 * Results requested for each primary-key mutation. Both row modes include status.
 *
 * <p>On {@code WAL} tables without a merge engine, requesting any result requires a previous-value
 * lookup for each full-row upsert. Merge engines and {@code FULL} tables already read the previous
 * value. For wide tables, size {@code client.writer.batch-size} with the response in mind: even
 * {@code delete} and {@code partialUpdate} can return full rows in {@link #OLD_ROW} or {@link
 * #NEW_ROW} mode.
 *
 * @since 1.1
 */
@PublicEvolving
public enum ReturnMode {
    /** Return neither status nor rows. */
    NONE(0),
    /** Return the mutation status without row images. */
    STATUS_ONLY(1),
    /**
     * Return the status and the resulting row. The row is null on {@code DELETED} and unchanged
     * (possibly absent) on {@code IGNORED}.
     */
    NEW_ROW(2),
    /**
     * Return the status and the previous row. The row is null on {@code INSERTED} and unchanged
     * (possibly absent) on {@code IGNORED}.
     */
    OLD_ROW(3);
    private final int value;

    ReturnMode(int value) {
        this.value = value;
    }

    /** Returns the wire code. */
    public int value() {
        return value;
    }

    /** Returns whether the previous row was requested. */
    @Internal
    public boolean includesOldRow() {
        return this == OLD_ROW;
    }

    /** Returns whether the resulting row was requested. */
    @Internal
    public boolean includesNewRow() {
        return this == NEW_ROW;
    }

    /** Returns whether any row image was requested. */
    @Internal
    public boolean includesRow() {
        return includesOldRow() || includesNewRow();
    }

    /** Decodes the request field, rejecting unknown modes. */
    public static ReturnMode from(int value) {
        switch (value) {
            case 0:
                return NONE;
            case 1:
                return STATUS_ONLY;
            case 2:
                return NEW_ROW;
            case 3:
                return OLD_ROW;
            default:
                throw new InvalidRequestException("Unknown return_mode: " + value);
        }
    }
}
