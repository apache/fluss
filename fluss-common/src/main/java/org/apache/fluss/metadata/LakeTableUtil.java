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
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.ReadableConfig;

import javax.annotation.Nullable;

import java.util.Optional;
import java.util.regex.Pattern;

/** Utility methods for resolving external lake table metadata. */
@Internal
public final class LakeTableUtil {

    private static final Pattern TIERING_GROUP_PATTERN = Pattern.compile("[A-Za-z0-9_-]{1,128}");

    private LakeTableUtil() {}

    /** Resolves the table path used to access the external datalake table. */
    public static TablePath resolveLakeTablePath(
            TablePath flussTablePath, ReadableConfig tableConfig) {
        String lakeDatabaseName =
                tableConfig
                        .getOptional(ConfigOptions.TABLE_DATALAKE_DATABASE_NAME)
                        .orElse(flussTablePath.getDatabaseName());
        String lakeTableName =
                tableConfig
                        .getOptional(ConfigOptions.TABLE_DATALAKE_TABLE_NAME)
                        .orElse(flussTablePath.getTableName());
        return TablePath.of(lakeDatabaseName, lakeTableName);
    }

    /** Returns the changed lake destination option key (database, table, or branch), if present. */
    public static Optional<String> getLakeTablePathOptionKey(TableChange tableChange) {
        String optionKey;
        if (tableChange instanceof TableChange.SetOption) {
            optionKey = ((TableChange.SetOption) tableChange).getKey();
        } else if (tableChange instanceof TableChange.ResetOption) {
            optionKey = ((TableChange.ResetOption) tableChange).getKey();
        } else {
            return Optional.empty();
        }
        if (ConfigOptions.TABLE_DATALAKE_DATABASE_NAME.key().equals(optionKey)
                || ConfigOptions.TABLE_DATALAKE_TABLE_NAME.key().equals(optionKey)
                || ConfigOptions.TABLE_DATALAKE_BRANCH.key().equals(optionKey)) {
            return Optional.of(optionKey);
        }
        return Optional.empty();
    }

    /** Returns whether the change affects the physical lake destination, including its branch. */
    public static boolean isLakeTablePathChange(TableChange tableChange) {
        return getLakeTablePathOptionKey(tableChange).isPresent();
    }

    /** Returns whether the given value is a valid tiering group name. */
    public static boolean isValidTieringGroup(@Nullable String group) {
        return group != null && TIERING_GROUP_PATTERN.matcher(group).matches();
    }
}
