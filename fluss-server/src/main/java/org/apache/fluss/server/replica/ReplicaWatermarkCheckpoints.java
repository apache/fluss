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

import static org.apache.fluss.server.replica.ReplicaManager.HIGH_WATERMARK_CHECKPOINT_FILE_NAME;

/** Replica watermark files shared by all buckets in one data directory. */
final class ReplicaWatermarkCheckpoints {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicaWatermarkCheckpoints.class);
    static final String ALL_INDEX_WATERMARK_CHECKPOINT_FILE_NAME = "all-index-watermark-checkpoint";

    private final OffsetCheckpointFile highWatermarkCheckpoint;
    private final File allIndexWatermarkFile;
    @Nullable private OffsetCheckpointFile allIndexWatermarkCheckpoint;
    private volatile boolean indexedReplicaLoaded;

    ReplicaWatermarkCheckpoints(File dataDir) throws IOException {
        highWatermarkCheckpoint =
                new OffsetCheckpointFile(new File(dataDir, HIGH_WATERMARK_CHECKPOINT_FILE_NAME));
        allIndexWatermarkFile = new File(dataDir, ALL_INDEX_WATERMARK_CHECKPOINT_FILE_NAME);
    }

    OffsetCheckpointFile highWatermarkCheckpoint() {
        return highWatermarkCheckpoint;
    }

    Reader newReader() {
        return new Reader();
    }

    void markIndexedReplicaLoaded() {
        indexedReplicaLoaded = true;
    }

    boolean hasLoadedIndexedReplica() {
        return indexedReplicaLoaded;
    }

    synchronized void write(
            Map<TableBucket, Long> highWatermarks, Map<TableBucket, Long> allIndexAckedOffsets) {
        write(highWatermarks, allIndexAckedOffsets, true);
    }

    synchronized void write(
            Map<TableBucket, Long> highWatermarks,
            Map<TableBucket, Long> allIndexAckedOffsets,
            boolean allowEmptyIndexOverwrite) {
        try {
            if (!highWatermarks.isEmpty()) {
                highWatermarkCheckpoint.write(highWatermarks);
            }
            if (!allIndexAckedOffsets.isEmpty()
                    || (allowEmptyIndexOverwrite && allIndexWatermarkFile.exists())) {
                allIndexWatermarkCheckpoint().write(allIndexAckedOffsets);
            }
        } catch (IOException e) {
            throw new LogStorageException("Error while writing to watermark checkpoint file", e);
        }
    }

    private synchronized Map<TableBucket, Long> readIndexOffsets() {
        if (!allIndexWatermarkFile.exists()) {
            return Collections.emptyMap();
        }
        try {
            return allIndexWatermarkCheckpoint().read();
        } catch (IOException | LogStorageException e) {
            LOG.warn(
                    "Failed to read {}, falling back to 0 for conservative index replay.",
                    allIndexWatermarkFile,
                    e);
            return Collections.emptyMap();
        }
    }

    private OffsetCheckpointFile allIndexWatermarkCheckpoint() throws IOException {
        if (allIndexWatermarkCheckpoint == null) {
            allIndexWatermarkCheckpoint = new OffsetCheckpointFile(allIndexWatermarkFile);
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
