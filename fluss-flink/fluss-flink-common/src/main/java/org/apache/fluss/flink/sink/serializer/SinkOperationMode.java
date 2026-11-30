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

package org.apache.fluss.flink.sink.serializer;

import org.apache.fluss.annotation.Internal;

import java.io.Serializable;

/** Describes how a SQL sink maps Flink row kinds to write operations. */
@Internal
public final class SinkOperationMode implements Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean appendOnly;
    private final boolean ignoreDelete;
    private final boolean retractEnabled;

    private SinkOperationMode(boolean appendOnly, boolean ignoreDelete, boolean retractEnabled) {
        this.appendOnly = appendOnly;
        this.ignoreDelete = ignoreDelete;
        this.retractEnabled = retractEnabled;
    }

    /** Mode for append-only (log) tables. */
    public static SinkOperationMode appendOnly(boolean ignoreDelete) {
        return new SinkOperationMode(true, ignoreDelete, false);
    }

    /** Mode for primary-key writes with explicit deletion. */
    public static SinkOperationMode upsert(boolean ignoreDelete) {
        return new SinkOperationMode(false, ignoreDelete, false);
    }

    /** Mode for aggregation writes with field retraction enabled. */
    public static SinkOperationMode retract(boolean ignoreDelete) {
        return new SinkOperationMode(false, ignoreDelete, true);
    }

    /** Returns whether the sink writes a log table. */
    public boolean isAppendOnly() {
        return appendOnly;
    }

    /** Returns whether the sink filters DELETE and UPDATE_BEFORE. */
    public boolean isIgnoreDelete() {
        return ignoreDelete;
    }

    /** Returns whether DELETE and UPDATE_BEFORE represent field retractions. */
    public boolean retractEnabled() {
        return retractEnabled;
    }

    @Override
    public String toString() {
        return String.format(
                "SinkOperationMode{appendOnly=%s, ignoreDelete=%s, retractEnabled=%s}",
                appendOnly, ignoreDelete, retractEnabled);
    }
}
