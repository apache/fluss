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
import org.apache.fluss.annotation.PublicEvolving;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;

import static org.apache.fluss.metadata.TablePath.detectInvalidName;

/**
 * A database name, table name and partition name combo. It's used to represent the physical path of
 * a bucket. If the bucket belongs to a partition (i.e., the table is a partitioned table), the
 * {@link #partitionName} will be not null, otherwise null.
 *
 * @since 0.2
 */
@PublicEvolving
public class PhysicalTablePath implements Serializable {

    private static final long serialVersionUID = 1L;

    private final TablePath tablePath;

    private final @Nullable String partitionName;

    // Cache hashCode as it is called in performance sensitive parts of the code (e.g.
    // RecordAccumulator.ready)
    private Integer hash;

    private PhysicalTablePath(TablePath tablePath, @Nullable String partitionName) {
        this.tablePath = tablePath;
        this.partitionName = partitionName;
    }

    public static PhysicalTablePath of(TablePath tablePath) {
        return new PhysicalTablePath(tablePath, null);
    }

    public static PhysicalTablePath of(TablePath tablePath, @Nullable String partitionName) {
        return new PhysicalTablePath(tablePath, partitionName);
    }

    public static PhysicalTablePath of(
            String databaseName, String tableName, @Nullable String partitionName) {
        return new PhysicalTablePath(TablePath.of(databaseName, tableName), partitionName);
    }

    public TablePath getTablePath() {
        return tablePath;
    }

    public String getDatabaseName() {
        return tablePath.getDatabaseName();
    }

    public String getTableName() {
        return tablePath.getTableName();
    }

    @Nullable
    public String getPartitionName() {
        return partitionName;
    }

    /**
     * Returns true if the database name, table name and the optional partition name are all valid.
     */
    public boolean isValid() {
        if (!getTablePath().isValid()) {
            return false;
        }

        if (partitionName != null) {
            String[] partitionValues = partitionName.split("\\$");
            for (String partitionValue : partitionValues) {
                if (detectInvalidName(partitionValue) != null) {
                    return false;
                }
            }
        }

        return true;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PhysicalTablePath that = (PhysicalTablePath) o;
        return Objects.equals(tablePath, that.tablePath)
                && Objects.equals(partitionName, that.partitionName);
    }

    @Override
    public int hashCode() {
        Integer h = this.hash;
        if (h == null) {
            int result = Objects.hash(tablePath, partitionName);
            this.hash = result;
            return result;
        } else {
            return h;
        }
    }

    @Override
    public String toString() {
        return partitionName == null
                ? tablePath.toString()
                : tablePath + "(p=" + partitionName + ")";
    }

    /** Identifies an index for route invalidation only. It has no separate catalog path. */
    @Internal
    public static final class IndexPath extends PhysicalTablePath {
        private static final long serialVersionUID = 1L;

        private final long indexTableId;

        public IndexPath(TablePath ownerTablePath, long indexTableId) {
            super(ownerTablePath, null);
            this.indexTableId = indexTableId;
        }

        public long getIndexTableId() {
            return indexTableId;
        }

        @Override
        public boolean equals(Object other) {
            return super.equals(other) && indexTableId == ((IndexPath) other).indexTableId;
        }

        @Override
        public int hashCode() {
            return 31 * super.hashCode() + Long.hashCode(indexTableId);
        }
    }
}
