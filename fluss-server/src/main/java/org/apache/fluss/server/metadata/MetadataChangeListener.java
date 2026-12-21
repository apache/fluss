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

package org.apache.fluss.server.metadata;

import org.apache.fluss.metadata.TablePath;

import java.util.Set;

/** Receives asynchronous topology invalidations after publication of the new snapshot. */
@FunctionalInterface
public interface MetadataChangeListener {
    /**
     * Reports affected paths and table generations, including both IDs on recreation. The sets are
     * immutable. Read the latest snapshot to resolve the current layout.
     */
    void onMetadataChanged(Set<TablePath> changedTablePaths, Set<Long> changedTableIds);
}
