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

package org.apache.fluss.flink.lake.split;

import org.apache.fluss.lake.source.TestingLakeSplit;
import org.apache.fluss.metadata.TableBucket;

import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.runtime.source.coordinator.SplitAssignmentTracker;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link LakeSnapshotSplit}. */
class LakeSnapshotSplitTest {

    @Test
    void testReaderFailureReturnsAllSplitsOfBucket() {
        LakeSnapshotSplit split0 = createSplit(0);
        LakeSnapshotSplit split1 = createSplit(1);
        SplitAssignmentTracker<LakeSnapshotSplit> tracker = new SplitAssignmentTracker<>();
        tracker.recordSplitAssignment(
                new SplitsAssignment<>(Collections.singletonMap(0, Arrays.asList(split0, split1))));

        // the reader fails before a checkpoint covers the assignment
        assertThat(tracker.getAndRemoveUncheckpointedAssignment(0, 0L))
                .extracting(LakeSnapshotSplit::splitId)
                .containsExactly(split0.splitId(), split1.splitId());
    }

    private static LakeSnapshotSplit createSplit(int splitIndex) {
        return new LakeSnapshotSplit(
                new TableBucket(1L, 0),
                null,
                new TestingLakeSplit(0, Collections.emptyList()),
                splitIndex);
    }
}
