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

package org.apache.fluss.lake.writer;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketDelta;

import javax.annotation.Nullable;

/**
 * A result of {@link LakeWriter#complete()} that can expose a staged position index to the
 * committer.
 */
@Internal
public interface StagedBucketProvider {

    /** Returns the staged position index for this bucket, or {@code null} if none was staged. */
    @Nullable
    StagedBucketDelta stagedBucket();
}
