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

package org.apache.fluss.lake.iceberg;

import org.apache.fluss.annotation.Internal;

/**
 * The behavior that differs between the Iceberg versions of the Iceberg lake plugins, apart from
 * the task writers. The plugin of an Iceberg version other than the one this module compiles
 * against registers its implementation as a service; {@link IcebergVersionAdapters#get()} returns
 * it.
 */
@Internal
public interface IcebergVersionAdapter {

    /** Prepares the running JVM for this Iceberg version, before the lake storage is created. */
    default void initialize() {}

    /**
     * Returns whether this Iceberg version can read state that was written with Java serialization
     * of the Iceberg classes of the default Iceberg lake plugin.
     */
    default boolean canReadJavaSerializedState() {
        return true;
    }
}
