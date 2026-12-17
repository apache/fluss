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

package org.apache.fluss.rpc.entity;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.protocol.ApiError;

import java.util.Collections;
import java.util.List;

/** Result of {@link ListOffsetsRequest} for each table bucket. */
@Internal
public class ListOffsetsResultForBucket extends ResultForBucket {
    /**
     * The visible offset for this table bucket. if the {@link ListOffsetsRequest} is from follower,
     * the offset is LogEndOffset(LEO), otherwise, the request is from client, it will be
     * HighWatermark(HW).
     */
    private final long offset;

    private final List<Long> splitOffsets;

    public ListOffsetsResultForBucket(TableBucket tableBucket, long offset) {
        this(tableBucket, offset, Collections.emptyList());
    }

    /** A high watermark with optional segment boundaries inside the pending interval. */
    public ListOffsetsResultForBucket(
            TableBucket tableBucket, long offset, List<Long> splitOffsets) {
        super(tableBucket, ApiError.NONE);
        this.offset = offset;
        this.splitOffsets = splitOffsets;
    }

    public ListOffsetsResultForBucket(TableBucket tableBucket, ApiError error) {
        super(tableBucket, error);
        this.offset = -1;
        this.splitOffsets = Collections.emptyList();
    }

    /** Returns the ordered offsets strictly inside the requested interval. */
    public List<Long> getSplitOffsets() {
        return splitOffsets;
    }

    public long getOffset() {
        return offset;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        ListOffsetsResultForBucket that = (ListOffsetsResultForBucket) o;
        return offset == that.offset && splitOffsets.equals(that.splitOffsets);
    }

    @Override
    public String toString() {
        return "ListOffsetsResultForBucket{"
                + "offset="
                + offset
                + ", tableBucket="
                + tableBucket
                + ", error="
                + error
                + '}';
    }
}
