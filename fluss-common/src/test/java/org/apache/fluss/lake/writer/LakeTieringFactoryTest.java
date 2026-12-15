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

import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeCommitter;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link LakeTieringFactory}. */
class LakeTieringFactoryTest {

    @Test
    void testDefaultCapabilities() {
        LakeTieringFactory<Void, Void> factory =
                new LakeTieringFactory<Void, Void>() {
                    @Override
                    public LakeWriter<Void> createLakeWriter(WriterInitContext context) {
                        return null;
                    }

                    @Override
                    public SimpleVersionedSerializer<Void> getWriteResultSerializer() {
                        return null;
                    }

                    @Override
                    public LakeCommitter<Void, Void> createLakeCommitter(
                            CommitterInitContext context) {
                        return null;
                    }

                    @Override
                    public SimpleVersionedSerializer<Void> getCommittableSerializer() {
                        return null;
                    }
                };

        assertThat(factory.supportsPartitionMarkDone()).isFalse();
        assertThat(factory.supportsDeletionVectors()).isFalse();
    }
}
