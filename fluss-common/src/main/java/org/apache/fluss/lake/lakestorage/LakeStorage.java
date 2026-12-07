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

package org.apache.fluss.lake.lakestorage;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.lake.lakestorage.LakeTableLookuperManager.LookupCacheOptions;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.metadata.TablePath;

/**
 * The LakeStorage interface defines how to implement lakehouse storage system such as Paimon and
 * Iceberg. It provides a method to create a lake tiering factory.
 *
 * @since 0.7
 */
@PublicEvolving
public interface LakeStorage {

    /**
     * Creates a lake tiering factory to create lake writers and committers.
     *
     * @return the lake tiering factory
     */
    LakeTieringFactory<?, ?> createLakeTieringFactory();

    /** Create lake catalog. */
    LakeCatalog createLakeCatalog();

    /**
     * Creates a lake source using the lake storage's default branch behavior.
     *
     * @param tablePath the resolved lake database and table name
     * @return a configured lake source
     */
    LakeSource<?> createLakeSource(TablePath tablePath);

    /**
     * Creates a lake source with the Fluss table's destination configuration. The lake source
     * provides capabilities for split planning and record reading, enabling efficient distributed
     * processing of lakehouse data.
     *
     * <p>The default implementation delegates to {@link #createLakeSource(TablePath)} when no
     * branch is configured. Implementations supporting explicit branches must override this method.
     *
     * @param tablePath the resolved lake database and table name
     * @param tableConfig the Fluss table configuration, including its target branch
     * @return a configured lake source
     * @throws UnsupportedOperationException if an explicit branch is configured but not supported
     */
    default LakeSource<?> createLakeSource(TablePath tablePath, TableConfig tableConfig) {
        if (tableConfig.getDataLakeBranch().isPresent()) {
            throw new UnsupportedOperationException(
                    "Reading a specific branch is not supported for this lake storage.");
        }
        return createLakeSource(tablePath);
    }

    /**
     * Creates a TabletServer-scoped manager for lake table lookupers and their shared resources.
     *
     * @param ioTmpDir local directory shared by lookupers for temporary files
     * @param options initial runtime resource settings
     * @return the lookuper manager
     */
    default LakeTableLookuperManager createLakeTableLookuperManager(
            String ioTmpDir, LookupCacheOptions options) {
        throw new UnsupportedOperationException(
                "Point lookup is not supported for this lake storage.");
    }
}
