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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;

import java.io.Serializable;

/**
 * A split of a union read of a table with deletion vectors: data files of a bucket in the lake, or
 * the bucket's log. It carries its deletion vectors, so a retried read returns the same rows.
 */
@Internal
public abstract class DeletionVectorAwareSplit implements Serializable {

    private static final long serialVersionUID = 1L;

    private final TableBucket tableBucket;

    DeletionVectorAwareSplit(TableBucket tableBucket) {
        this.tableBucket = tableBucket;
    }

    /** Returns the bucket the split belongs to. */
    public TableBucket getTableBucket() {
        return tableBucket;
    }
}
