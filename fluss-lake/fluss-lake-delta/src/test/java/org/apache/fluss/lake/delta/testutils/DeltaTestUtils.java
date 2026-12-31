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

package org.apache.fluss.lake.delta.testutils;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.lake.lakestorage.TestingLakeCatalogContext;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.types.DataTypes;

/** Utilities shared by the Delta Lake tests. */
public class DeltaTestUtils {

    /** The number of buckets of the table of {@link #logTableDescriptor}. */
    public static final int BUCKET_NUM = 3;

    private DeltaTestUtils() {}

    /** Creates the descriptor of a log table with datalake enabled. */
    public static TableDescriptor logTableDescriptor(boolean isPartitioned) {
        TableDescriptor.Builder builder =
                TableDescriptor.builder()
                        .schema(
                                Schema.newBuilder()
                                        .column("a", DataTypes.INT())
                                        .column("b", DataTypes.STRING())
                                        .column("c", DataTypes.STRING())
                                        .column("tags", DataTypes.ARRAY(DataTypes.STRING()))
                                        .column("ts", DataTypes.TIMESTAMP_LTZ(3))
                                        .build())
                        .distributedBy(BUCKET_NUM)
                        .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true);
        if (isPartitioned) {
            builder.partitionedBy("c");
        }
        return builder.build();
    }

    /** The context of CREATE TABLE. The default one is turning on tiering for an existing table. */
    public static TestingLakeCatalogContext creatingFlussTable() {
        return new TestingLakeCatalogContext() {
            @Override
            public boolean isCreatingFlussTable() {
                return true;
            }
        };
    }
}
