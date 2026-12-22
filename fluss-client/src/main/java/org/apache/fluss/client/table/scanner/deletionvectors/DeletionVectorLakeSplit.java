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
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.metadata.TableBucket;

import javax.annotation.Nullable;

/** A data file of a bucket in the lake, with the positions of its rows to skip. */
@Internal
public final class DeletionVectorLakeSplit implements DeletionVectorSplit {

    private static final long serialVersionUID = 1L;

    private final TableBucket tableBucket;
    private final LakeSplit lakeSplit;
    @Nullable private final byte[] deletionVector;

    public DeletionVectorLakeSplit(
            TableBucket tableBucket, LakeSplit lakeSplit, @Nullable byte[] deletionVector) {
        this.tableBucket = tableBucket;
        this.lakeSplit = lakeSplit;
        this.deletionVector = deletionVector;
    }

    @Override
    public TableBucket getTableBucket() {
        return tableBucket;
    }

    public LakeSplit getLakeSplit() {
        return lakeSplit;
    }

    /** Returns the serialized deletion vector of the data file, or null to skip no row. */
    @Nullable
    public byte[] getDeletionVector() {
        return deletionVector;
    }
}
