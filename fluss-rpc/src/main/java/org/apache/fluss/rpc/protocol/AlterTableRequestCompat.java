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

import org.apache.fluss.config.cluster.ColumnPositionType;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.rpc.messages.AlterTableRequest;
import org.apache.fluss.rpc.messages.PbAddColumn;

/** Operation tags and legacy schema change checks for ALTER_TABLE. */
public final class AlterTableRequestCompat {
    // Field numbers of the repeated operation lists in AlterTableRequest.
    public static final int ADD = 4;
    public static final int DROP = 5;
    public static final int RENAME = 6;
    public static final int MODIFY = 7;

    private AlterTableRequestCompat() {}

    /** Checks the existing ALTER_TABLE v0 restriction before sending or applying changes. */
    public static void validateVersion(AlterTableRequest request, short version) {
        if (version < 1 && !isLegacyAppend(request)) {
            throw new UnsupportedVersionException(
                    "Only top-level ADD COLUMN LAST is supported by ALTER_TABLE version 0.");
        }
    }

    /** Returns whether a legacy Coordinator can apply every schema change in this request. */
    public static boolean isLegacyAppend(AlterTableRequest request) {
        return request.getDropColumnsCount() == 0
                && request.getRenameColumnsCount() == 0
                && request.getModifyColumnsCount() == 0
                && request.getAddColumnsList().stream()
                        .allMatch(AlterTableRequestCompat::isTopLevelAppend);
    }

    private static boolean isTopLevelAppend(PbAddColumn add) {
        return !add.getColumnName().contains(".")
                && add.getColumnPositionType() == ColumnPositionType.LAST.value()
                && !add.hasAfterColumn();
    }
}
