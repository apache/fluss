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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.InvalidAlterTableException;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Parses qualified column references for schema changes. */
@Internal
public final class ColumnPath {
    private static final Pattern SEGMENT = Pattern.compile("`((?:[^`]|``)++)`|([^.`]+)");

    private ColumnPath() {}

    /** Parses a path with SQL backtick escaping, rejecting empty or partially quoted names. */
    public static List<String> parse(String path) {
        List<String> names = new ArrayList<>();
        Matcher matcher = SEGMENT.matcher(path);
        int start = 0;
        while (matcher.region(start, path.length()).lookingAt()) {
            names.add(
                    matcher.group(1) == null
                            ? matcher.group(2)
                            : matcher.group(1).replace("``", "`"));
            if (matcher.end() == path.length()) {
                return names;
            }
            if (path.charAt(matcher.end()) != '.') {
                break;
            }
            start = matcher.end() + 1;
        }
        throw new InvalidAlterTableException("Invalid column path: " + path);
    }
}
