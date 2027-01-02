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

package org.apache.fluss.server.kv.deletionvectors;

import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.IndexCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.rocksdb.RocksIteratorWrapper;
import org.apache.fluss.utils.FileUtils;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.Checkpoint;
import io.github.fluss_contrib.rocksdb.IngestExternalFileOptions;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The local copy of a bucket's position index, which maps each key to the data file and row
 * position of its row in a lake snapshot. Ingesting the index deltas after that snapshot moves it
 * to a later one.
 */
@NotThreadSafe
final class PositionIndex implements Closeable {

    private static final int MAX_DELTAS_BETWEEN_CHECKPOINTS = 50;

    // each RocksDB instance has its own directory in it
    private final File dir;
    @Nullable private final Cache blockCache;
    @Nullable private final WriteBufferManager writeBufferManager;

    private RocksDBInstance rocksDB;
    private final Map<Long, String> dataFileNamesById = new HashMap<>();

    // The last checkpoint that this RocksDB instance has stored, whose SSTs the next one reuses.
    // Not set while the next one is written or after it failed, nor for a loaded checkpoint, whose
    // SSTs belong to another instance.
    @Nullable private IndexCheckpoint previousCheckpoint;

    // of the last checkpoint, 0 if there is none
    private long checkpointBytes;
    private int deltasSinceCheckpoint;
    private long deltaBytesSinceCheckpoint;

    private PositionIndex(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        this.dir = dir;
        this.blockCache = blockCache;
        this.writeBufferManager = writeBufferManager;
        this.rocksDB = openRocksDB(null);
    }

    /** Opens the index of an empty lake in {@code dir}, whose files it deletes. */
    static PositionIndex open(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        FileUtils.deleteDirectory(dir);
        return new PositionIndex(dir, blockCache, writeBufferManager);
    }

    /**
     * Loads {@code checkpoint}, if there is one, and the deltas after it into this index. It must
     * be empty, as only a bucket that isn't in the lake can start over. A failure changes nothing.
     */
    void initialize(@Nullable LocalBucketCheckpoint checkpoint, List<LocalBucketDelta> deltas)
            throws IOException {
        checkState(isEmpty(), "A position index with rows can't be initialized.");
        // before their files are moved
        long loadedCheckpointBytes = checkpoint == null ? 0 : sizeOf(checkpoint.getLocalDir());
        List<String> deltaSstPaths = localSstPathsOf(deltas);
        long deltaBytes = sizeOf(deltaSstPaths);
        RocksDBInstance newRocksDB = openRocksDB(checkpoint);
        try {
            ingestSsts(newRocksDB, deltaSstPaths);
        } catch (Throwable t) {
            newRocksDB.close();
            throw t;
        }
        rocksDB.close();
        rocksDB = newRocksDB;
        dataFileNamesById.clear();
        if (checkpoint != null) {
            dataFileNamesById.putAll(checkpoint.getDataFileNamesById());
        }
        updateDataFileNames(deltas);
        previousCheckpoint = null;
        checkpointBytes = loadedCheckpointBytes;
        deltasSinceCheckpoint = deltas.size();
        deltaBytesSinceCheckpoint = deltaBytes;
    }

    /** Opens {@code checkpoint}, whose files it moves, or an empty instance if there is none. */
    private RocksDBInstance openRocksDB(@Nullable LocalBucketCheckpoint checkpoint)
            throws IOException {
        File instanceDir = new File(dir, UUID.randomUUID().toString());
        if (checkpoint == null) {
            return RocksDBInstance.openEmpty(instanceDir, blockCache, writeBufferManager);
        }
        Files.move(checkpoint.getLocalDir().toPath(), instanceDir.toPath());
        return RocksDBInstance.openCheckpoint(instanceDir, blockCache, writeBufferManager);
    }

    /** Ingests {@code deltas} in order. A failure changes nothing. */
    void ingest(List<LocalBucketDelta> deltas) throws IOException {
        List<String> deltaSstPaths = localSstPathsOf(deltas);
        long deltaBytes = sizeOf(deltaSstPaths);
        ingestSsts(rocksDB, deltaSstPaths);
        updateDataFileNames(deltas);
        deltasSinceCheckpoint += deltas.size();
        deltaBytesSinceCheckpoint += deltaBytes;
    }

    private boolean isEmpty() {
        try (RocksIteratorWrapper iterator =
                new RocksIteratorWrapper(rocksDB.db().newIterator(rocksDB.cfHandle()))) {
            iterator.seekToFirst();
            return !iterator.isValid();
        }
    }

    /** Moves the SSTs into {@code rocksDB} in one atomic call, in which the later ones win. */
    private static void ingestSsts(RocksDBInstance rocksDB, List<String> localSstPaths)
            throws IOException {
        if (localSstPaths.isEmpty()) {
            return;
        }
        try (IngestExternalFileOptions options =
                new IngestExternalFileOptions().setMoveFiles(true)) {
            rocksDB.db().ingestExternalFile(rocksDB.cfHandle(), localSstPaths, options);
        } catch (RocksDBException e) {
            throw new IOException("Failed to ingest index SSTs", e);
        }
    }

    private void updateDataFileNames(List<LocalBucketDelta> deltas) {
        for (LocalBucketDelta delta : deltas) {
            if (!delta.getRemovedFiles().isEmpty()) {
                dataFileNamesById.values().removeAll(new HashSet<>(delta.getRemovedFiles()));
            }
            dataFileNamesById.putAll(delta.getAddedFiles());
        }
    }

    private static List<String> localSstPathsOf(List<LocalBucketDelta> deltas) {
        return deltas.stream()
                .flatMap(delta -> delta.getLocalSsts().stream())
                .collect(Collectors.toList());
    }

    private static long sizeOf(List<String> files) {
        return files.stream().mapToLong(file -> new File(file).length()).sum();
    }

    private static long sizeOf(File dir) throws IOException {
        return Arrays.stream(FileUtils.listDirectory(dir.toPath()))
                .mapToLong(file -> file.toFile().length())
                .sum();
    }

    boolean needsCheckpoint() {
        // Bounds the number of deltas, so that idle buckets don't prevent the coordinator from
        // trimming the index history.
        if (deltasSinceCheckpoint >= MAX_DELTAS_BETWEEN_CHECKPOINTS) {
            return true;
        }
        // Once the deltas are as large as the last checkpoint, a new one limits what a new leader
        // downloads.
        return deltaBytesSinceCheckpoint > 0 && deltaBytesSinceCheckpoint >= checkpointBytes;
    }

    @Nullable
    IndexCheckpoint getAndClearPreviousCheckpoint() {
        IndexCheckpoint checkpoint = previousCheckpoint;
        previousCheckpoint = null;
        return checkpoint;
    }

    /** Links the files of the index in {@code checkpointDir}, which must not exist. */
    PendingCheckpoint createCheckpoint(File checkpointDir) throws IOException {
        try (Checkpoint checkpoint = Checkpoint.create(rocksDB.db())) {
            checkpoint.createCheckpoint(checkpointDir.getPath());
        } catch (RocksDBException e) {
            throw new IOException("Failed to create a checkpoint of the position index", e);
        }
        return new PendingCheckpoint(checkpointDir);
    }

    /** Counts only the deltas after {@code checkpoint} from now on. */
    void completeCheckpoint(PendingCheckpoint checkpoint, IndexCheckpoint storedCheckpoint) {
        if (checkpoint.rocksDB != rocksDB) {
            // initialized again meanwhile
            return;
        }
        previousCheckpoint = storedCheckpoint;
        checkpointBytes = checkpoint.bytes;
        deltasSinceCheckpoint -= checkpoint.deltas;
        deltaBytesSinceCheckpoint -= checkpoint.deltaBytes;
    }

    /**
     * Returns the rows of {@code keys}, by data file. It throws if a key has none, as its outdated
     * row would stay visible in the lake.
     */
    Map<String, Roaring64NavigableMap> lookup(List<byte[]> keys) throws IOException {
        if (keys.isEmpty()) {
            return Collections.emptyMap();
        }
        List<byte[]> values;
        try {
            values = rocksDB.db().multiGetAsList(keys);
        } catch (RocksDBException e) {
            throw new IOException("Failed to look up row positions", e);
        }
        Map<String, Roaring64NavigableMap> rows = new HashMap<>();
        for (byte[] value : values) {
            checkState(value != null, "The position index has no row for a key in the lake.");
            FilePos position = FilePos.decode(value);
            String dataFile = dataFileNamesById.get(position.getFileId());
            checkState(
                    dataFile != null,
                    "The position index has no data file with id %s.",
                    position.getFileId());
            rows.computeIfAbsent(dataFile, file -> new Roaring64NavigableMap())
                    .addLong(position.getRowPosition());
        }
        return rows;
    }

    @Override
    public void close() {
        rocksDB.close();
    }

    /** A local checkpoint that isn't stored yet. */
    final class PendingCheckpoint {
        final LocalBucketCheckpoint localCheckpoint;
        private final RocksDBInstance rocksDB;
        private final long bytes;
        private final int deltas;
        private final long deltaBytes;

        private PendingCheckpoint(File checkpointDir) throws IOException {
            localCheckpoint =
                    new LocalBucketCheckpoint(checkpointDir, new HashMap<>(dataFileNamesById));
            rocksDB = PositionIndex.this.rocksDB;
            bytes = sizeOf(checkpointDir);
            deltas = deltasSinceCheckpoint;
            deltaBytes = deltaBytesSinceCheckpoint;
        }
    }
}
