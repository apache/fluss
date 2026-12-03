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

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.encode.KvNamespace;

/** A generic implementation of {@link LogRecord} which is backed by generic Java objects. */
@PublicEvolving
public class GenericRecord implements LogRecord {
    private final long logOffset;
    private final long timestamp;
    private final ChangeType changeType;
    private final InternalRow row;

    public GenericRecord(long logOffset, long timestamp, ChangeType changeType, InternalRow row) {
        this.logOffset = logOffset;
        this.timestamp = timestamp;
        this.changeType = changeType;
        this.row = row;
    }

    @Override
    public KvNamespace namespace() {
        return KvNamespace.DATA;
    }

    @Override
    public long logOffset() {
        return logOffset;
    }

    @Override
    public long timestamp() {
        return timestamp;
    }

    @Override
    public ChangeType getChangeType() {
        return changeType;
    }

    @Override
    public InternalRow getRow() {
        return row;
    }
}
