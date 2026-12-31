/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.record;

import org.apache.fluss.record.FileLogProjection.ProjectionInfo;
import org.apache.fluss.shaded.guava32.com.google.common.cache.Cache;
import org.apache.fluss.shaded.guava32.com.google.common.cache.CacheBuilder;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.time.Duration;
import java.util.Arrays;

/**
 * Caches the physical projection for each table, batch schema, reader schema and selection. The
 * same positions can refer to different fields in different reader schemas.
 */
@ThreadSafe
public class ProjectionPushdownCache {

    final Cache<ProjectionKey, ProjectionInfo> projectionCache;

    public ProjectionPushdownCache() {
        // currently, the cache is shared at TabletServer level, so we give a large max size, but
        // give a short expiration time.
        // TODO: make the cache parameter configurable
        this.projectionCache =
                CacheBuilder.newBuilder()
                        .maximumSize(1000)
                        .expireAfterAccess(Duration.ofMinutes(3))
                        .build();
    }

    @Nullable
    ProjectionInfo getProjectionInfo(ProjectionKey key) {
        return projectionCache.getIfPresent(key);
    }

    void setProjectionInfo(ProjectionKey key, ProjectionInfo projectionInfo) {
        projectionCache.put(key, projectionInfo);
    }

    static final class ProjectionKey {
        private final long tableId;
        private final short schemaId;
        private final int readerSchemaId;
        private final int[] readerPositions;

        ProjectionKey(long tableId, short schemaId, int readerSchemaId, int[] readerPositions) {
            this.tableId = tableId;
            this.schemaId = schemaId;
            this.readerSchemaId = readerSchemaId;
            this.readerPositions = readerPositions;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof ProjectionKey)) {
                return false;
            }
            ProjectionKey that = (ProjectionKey) o;
            return tableId == that.tableId
                    && schemaId == that.schemaId
                    && readerSchemaId == that.readerSchemaId
                    && Arrays.equals(readerPositions, that.readerPositions);
        }

        @Override
        public int hashCode() {
            int result = 31 * Long.hashCode(tableId) + schemaId;
            result = 31 * result + readerSchemaId;
            return 31 * result + Arrays.hashCode(readerPositions);
        }
    }
}
