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

package org.apache.fluss.lake.dv;

import org.apache.fluss.annotation.Internal;

/**
 * Checks the format versions of durable files. Writers write the newest version they know, and
 * readers refuse a version newer than they know.
 */
@Internal
public final class FormatVersions {

    private FormatVersions() {}

    /**
     * Checks that this release can read {@code version}, i.e. that it is between 1 and {@code
     * newest}.
     *
     * @param source where the version was read from, used in the error message
     * @throws IllegalStateException if this release cannot read the version
     */
    public static void check(Object source, int version, int newest) {
        if (version < 1 || version > newest) {
            throw new IllegalStateException(
                    String.format(
                            "Cannot read %s: its format version %d is unknown; this Fluss version"
                                    + " reads format versions up to %d.",
                            source, version, newest));
        }
    }
}
