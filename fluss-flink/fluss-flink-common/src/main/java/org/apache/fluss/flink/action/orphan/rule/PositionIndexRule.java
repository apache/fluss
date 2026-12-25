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

package org.apache.fluss.flink.action.orphan.rule;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.fs.FsPath;

import java.util.regex.Pattern;

/**
 * Rule for the files of staged parts and position index deltas. Only unregistered ones are scanned,
 * so the rule checks just the file's name and age.
 */
@Internal
public final class PositionIndexRule implements FileRule {

    private static final Pattern INDEX_FILE_PATTERN =
            Pattern.compile(".*/rowPos/(staging|deltas)/\\d+/(.+/)?[^/]+\\.(sst|manifest)");

    @Override
    public RuleId id() {
        return RuleId.POSITION_INDEX;
    }

    @Override
    public Decision evaluate(FileMeta file, BucketActiveRefs activeRefs, long cutoffMillis) {
        if (!isIndexFile(file.path())) {
            return Decision.SKIP_UNKNOWN;
        }
        return file.modificationTime() < cutoffMillis ? Decision.DELETE : Decision.DEFER;
    }

    static boolean isIndexFile(FsPath path) {
        return INDEX_FILE_PATTERN.matcher(path.getPath()).matches();
    }
}
