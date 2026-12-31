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

import java.util.Map;

/** Data files of a bucket in the lake, with the positions of their deleted rows. */
@Internal
public final class DeletionVectorAwareLakeSplit extends DeletionVectorAwareSplit {

    private static final long serialVersionUID = 1L;

    private final LakeSplit lakeSplit;
    private final Map<String, byte[]> deletionVectors;

    public DeletionVectorAwareLakeSplit(
            TableBucket tableBucket, LakeSplit lakeSplit, Map<String, byte[]> deletionVectors) {
        super(tableBucket);
        this.lakeSplit = lakeSplit;
        this.deletionVectors = deletionVectors;
    }

    public LakeSplit getLakeSplit() {
        return lakeSplit;
    }

    /**
     * Returns the serialized deletion vectors by data file name. Files without deletes have none.
     */
    public Map<String, byte[]> getDeletionVectors() {
        return deletionVectors;
    }
}
