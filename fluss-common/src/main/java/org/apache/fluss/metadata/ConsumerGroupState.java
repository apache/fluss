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

package org.apache.fluss.metadata;

import org.apache.fluss.annotation.PublicEvolving;

/** State of a consumer group on its owner. */
@PublicEvolving
public enum ConsumerGroupState {
    UNKNOWN(0),
    EMPTY(1),
    ASSIGNING(2),
    RECONCILING(3),
    STABLE(4),
    DEAD(5);

    private final int code;

    ConsumerGroupState(int code) {
        this.code = code;
    }

    /** Returns the stable protocol code. */
    public int getCode() {
        return code;
    }

    /** Returns UNKNOWN for codes from an unrecognized protocol version. */
    public static ConsumerGroupState fromCode(int code) {
        for (ConsumerGroupState state : values()) {
            if (state.code == code) {
                return state;
            }
        }
        return UNKNOWN;
    }
}
