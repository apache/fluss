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

package org.apache.fluss.server.replica;

import org.apache.fluss.exception.LogStorageException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.log.checkpoint.OffsetCheckpointFile;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;

/** Replica watermark files shared by all buckets in one data directory. */
final class ReplicaWatermarkCheckpoints {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicaWatermarkCheckpoints.class);
    static final String HIGH_WATERMARK_CHECKPOINT_FILE_NAME = "high-watermark-checkpoint";
    static final String ALL_INDEX_WATERMARK_CHECKPOINT_FILE_NAME = "all-index-watermark-checkpoint";

    private final OffsetCheckpointFile highWatermarkCheckpoint;
    private final File allIndexWatermarkFile;
    @Nullable private OffsetCheckpointFile allIndexWatermarkCheckpoint;
    private boolean hasWrittenIndexOffsets;

    ReplicaWatermarkCheckpoints(File dataDir) throws IOException {
        highWatermarkCheckpoint =
                new OffsetCheckpointFile(new File(dataDir, HIGH_WATERMARK_CHECKPOINT_FILE_NAME));
        allIndexWatermarkFile = new File(dataDir, ALL_INDEX_WATERMARK_CHECKPOINT_FILE_NAME);
    }

    Reader newReader() {
        return new Reader();
    }

    void writeHighWatermarks(Map<TableBucket, Long> highWatermarks) {
        highWatermarkCheckpoint.write(highWatermarks);
    }

    void writeIndexOffsets(Map<TableBucket, Long> offsets) {
        // Preserve the previous run's checkpoint until this manager has written index progress.
        // Once the last indexed replica leaves, clear its entries just once.
        if (!offsets.isEmpty() || hasWrittenIndexOffsets) {
            allIndexWatermarkCheckpoint().write(offsets);
            hasWrittenIndexOffsets = !offsets.isEmpty();
        }
    }

    private Map<TableBucket, Long> readIndexOffsets() {
        if (!allIndexWatermarkFile.exists()) {
            return Collections.emptyMap();
        }
        try {
            return allIndexWatermarkCheckpoint().read();
        } catch (LogStorageException e) {
            LOG.warn(
                    "Failed to read {}, falling back to 0 for conservative index replay.",
                    allIndexWatermarkFile,
                    e);
            return Collections.emptyMap();
        }
    }

    private synchronized OffsetCheckpointFile allIndexWatermarkCheckpoint() {
        if (allIndexWatermarkCheckpoint == null) {
            try {
                allIndexWatermarkCheckpoint = new OffsetCheckpointFile(allIndexWatermarkFile);
            } catch (IOException e) {
                throw new LogStorageException("Error opening " + allIndexWatermarkFile, e);
            }
        }
        return allIndexWatermarkCheckpoint;
    }

    final class Reader {
        private final OffsetCheckpointFile.LazyOffsetCheckpoints highWatermarks =
                new OffsetCheckpointFile.LazyOffsetCheckpoints(highWatermarkCheckpoint);
        @Nullable private Map<TableBucket, Long> indexOffsets;

        Optional<Long> readHighWatermark(TableBucket tableBucket) {
            return highWatermarks.fetch(tableBucket);
        }

        long readAllIndexAckedOffset(TableBucket tableBucket) {
            if (indexOffsets == null) {
                indexOffsets = readIndexOffsets();
            }
            return indexOffsets.getOrDefault(tableBucket, 0L);
        }
    }
}
