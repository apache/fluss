/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.metadata.kafka.partition;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.row.InternalRow;

import javax.annotation.Nullable;

/** Record inputs supplied by a Kafka write plan. */
@Internal
public interface KafkaRecordEvalContext {

    /** Returns the record timestamp in milliseconds, or null when absent. */
    @Nullable
    Long timestamp();

    /** Returns the logical Kafka partition of the Produce request. */
    int partition();

    /** Returns the ingestion time of the batch in milliseconds. */
    long ingestionTime();

    /** Returns the assembled table row containing the decoded value and system columns. */
    InternalRow row();

    /** Returns the last header of this name decoded as UTF-8, or null when absent. */
    @Nullable
    String header(String name);
}
