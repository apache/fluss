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

package org.apache.fluss.lake.delta.utils;

import org.apache.fluss.types.DataTypeRoot;

import java.util.EnumSet;
import java.util.Set;

/** Utilities for the Delta partition columns of a partitioned Fluss table. */
public class DeltaPartitionLiterals {

    /**
     * The Fluss partition key types that can be Delta partition columns. Delta has no TIME type,
     * and it encodes binary partition values as text, which can't hold arbitrary bytes.
     */
    private static final Set<DataTypeRoot> SUPPORTED_TYPES =
            EnumSet.of(
                    DataTypeRoot.CHAR,
                    DataTypeRoot.STRING,
                    DataTypeRoot.BOOLEAN,
                    DataTypeRoot.TINYINT,
                    DataTypeRoot.SMALLINT,
                    DataTypeRoot.INTEGER,
                    DataTypeRoot.BIGINT,
                    DataTypeRoot.FLOAT,
                    DataTypeRoot.DOUBLE,
                    DataTypeRoot.DATE,
                    DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE,
                    DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE);

    private DeltaPartitionLiterals() {}

    /** Returns whether a Fluss partition key of the given type can be a Delta partition column. */
    public static boolean isSupported(DataTypeRoot type) {
        return SUPPORTED_TYPES.contains(type);
    }
}
