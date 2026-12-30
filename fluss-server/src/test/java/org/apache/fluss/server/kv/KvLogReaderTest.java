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

package org.apache.fluss.server.kv;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.log.FetchIsolation;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogTestBase;
import org.apache.fluss.server.replica.Replica;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link KvLogReader}. */
class KvLogReaderTest extends RemoteLogTestBase {

    private @TempDir File downloadDir;
    private LogTablet log;
    private KvLogReader logReader;

    /** Leaves the start of the log only in the remote log. */
    @BeforeEach
    public void setup() throws Exception {
        super.setup();
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 0);
        makeLogTableAsLeader(tb, false);
        Replica replica = replicaManager.getReplicaOrException(tb);
        log = replica.getLogTablet();
        addMultiSegmentsToLogTablet(log, 5);
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        assertThat(log.localLogStartOffset()).isPositive();
        logReader =
                new KvLogReader(
                        log,
                        remoteLogManager,
                        replica.getSchemaGetter(),
                        replica.getTableInfo().getTableConfig(),
                        Integer.MAX_VALUE,
                        2,
                        2);
    }

    @Test
    void testReadRemoteThenLocalLog() throws Exception {
        long logEnd = log.localLogEndOffset();
        assertThat(read(0, Long.MAX_VALUE, FetchIsolation.LOG_END)).isEqualTo(logEnd);

        // the high watermark ends a read, too
        long highWatermark = log.localLogStartOffset() + 10;
        log.updateHighWatermark(highWatermark);
        assertThat(read(0, Long.MAX_VALUE, FetchIsolation.HIGH_WATERMARK))
                .isEqualTo(log.getHighWatermark())
                .isLessThan(logEnd);
    }

    @Test
    void testReadRemoteLogUpToEndOffset() throws Exception {
        long endOffset = log.localLogStartOffset() - 5;
        assertThat(read(0, endOffset, FetchIsolation.LOG_END)).isEqualTo(endOffset);
    }

    /** Checks that the batches follow each other, and returns the next offset after them. */
    private long read(long startOffset, long endOffset, FetchIsolation isolation) throws Exception {
        List<Long> batchOffsets = new ArrayList<>();
        batchOffsets.add(startOffset);
        long nextOffset =
                logReader.readBatches(
                        startOffset,
                        endOffset,
                        isolation,
                        downloadDir,
                        batch -> {
                            assertThat(batch.baseLogOffset())
                                    .isEqualTo(batchOffsets.get(batchOffsets.size() - 1));
                            batchOffsets.add(batch.nextLogOffset());
                        });
        assertThat(batchOffsets.get(batchOffsets.size() - 1)).isEqualTo(nextOffset);
        // the downloaded segments are gone
        assertThat(new File(downloadDir, "tmp").list()).isEmpty();
        return nextOffset;
    }
}
