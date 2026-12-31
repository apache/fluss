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
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketCheckpoint;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;
import org.apache.fluss.rocksdb.RocksIteratorWrapper;
import org.apache.fluss.server.utils.ResourceGuard;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.EnvOptions;
import io.github.fluss_contrib.rocksdb.IngestExternalFileOptions;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.SstFileWriter;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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

    private final RocksDBInstance rocksDB;
    private final Map<Long, String> dataFileNamesById = new HashMap<>();
    // a close waits for a running checkpoint
    private final ResourceGuard guard = new ResourceGuard();

    // of the last checkpoint, 0 if there is none
    private long checkpointBytes;
    private int deltasSinceCheckpoint;
    private long deltaBytesSinceCheckpoint;

    private PositionIndex(RocksDBInstance rocksDB) {
        this.rocksDB = rocksDB;
    }

    /** Opens the index of an empty lake in {@code dir}; see {@link RocksDBInstance#openEmpty}. */
    static PositionIndex open(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        return new PositionIndex(RocksDBInstance.openEmpty(dir, blockCache, writeBufferManager));
    }

    /**
     * Loads {@code checkpoint}, if there is one, and the deltas after it into this index. It must
     * be empty, as keys deleted before the checkpoint would stay in it. A failure changes nothing.
     */
    void initialize(@Nullable LocalBucketCheckpoint checkpoint, List<LocalBucketDelta> deltas)
            throws IOException {
        checkState(isEmpty(), "A position index with rows can't be initialized.");
        List<String> checkpointSstPaths =
                checkpoint == null ? Collections.emptyList() : checkpoint.getLocalSstPaths();
        List<String> deltaSstPaths = localSstPathsOf(deltas);
        long loadedCheckpointBytes = sizeOf(checkpointSstPaths);
        long deltaBytes = sizeOf(deltaSstPaths);
        List<String> localSstPaths = new ArrayList<>(checkpointSstPaths);
        localSstPaths.addAll(deltaSstPaths);
        ingestSsts(localSstPaths);
        dataFileNamesById.clear();
        if (checkpoint != null) {
            dataFileNamesById.putAll(checkpoint.getDataFileNamesById());
        }
        updateDataFileNames(deltas);
        checkpointBytes = loadedCheckpointBytes;
        deltasSinceCheckpoint = deltas.size();
        deltaBytesSinceCheckpoint = deltaBytes;
    }

    /** Ingests {@code deltas} in order. A failure changes nothing. */
    void ingest(List<LocalBucketDelta> deltas) throws IOException {
        List<String> deltaSstPaths = localSstPathsOf(deltas);
        long deltaBytes = sizeOf(deltaSstPaths);
        ingestSsts(deltaSstPaths);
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

    /** Moves the SSTs into the index in one atomic call, in which the later ones win. */
    private void ingestSsts(List<String> localSstPaths) throws IOException {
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

    CheckpointWriter newCheckpointWriter() throws IOException {
        return new CheckpointWriter();
    }

    /** Counts only the deltas after the checkpoint of {@code writer} from now on. */
    void completeCheckpoint(CheckpointWriter writer) {
        checkpointBytes = writer.sstBytes;
        deltasSinceCheckpoint -= writer.deltas;
        deltaBytesSinceCheckpoint -= writer.deltaBytes;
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
        guard.close();
        rocksDB.close();
    }

    /** Writes the index as it was when this writer was created. */
    final class CheckpointWriter implements Closeable {
        private final ResourceGuard.Lease lease;
        private final ReadOptions readOptions;
        private final RocksIteratorWrapper iterator;
        final Map<Long, String> dataFileNamesById;
        private final int deltas;
        private final long deltaBytes;
        private long sstBytes;

        private CheckpointWriter() throws IOException {
            // before the native resources, as it fails if the index is closing
            lease = guard.acquireResource();
            // must not evict the KV tablet's blocks from the cache they share
            readOptions = new ReadOptions().setFillCache(false);
            iterator =
                    new RocksIteratorWrapper(
                            rocksDB.db().newIterator(rocksDB.cfHandle(), readOptions));
            dataFileNamesById = new HashMap<>(PositionIndex.this.dataFileNamesById);
            deltas = deltasSinceCheckpoint;
            deltaBytes = deltaBytesSinceCheckpoint;
        }

        /** Writes the index to an SST in {@code dir}, or returns null if it is empty. */
        @Nullable
        File writeSst(File dir) throws IOException {
            iterator.seekToFirst();
            if (!iterator.isValid()) {
                return null;
            }
            Files.createDirectories(dir.toPath());
            File sst = new File(dir, "index.sst");
            try (EnvOptions envOptions = new EnvOptions();
                    Options options = new Options();
                    SstFileWriter writer = new SstFileWriter(envOptions, options)) {
                writer.open(sst.getPath());
                for (; iterator.isValid(); iterator.next()) {
                    checkState(!guard.isClosed(), "The position index is closing.");
                    writer.put(iterator.key(), iterator.value());
                }
                writer.finish();
            } catch (RocksDBException e) {
                throw new IOException("Failed to write the index SST " + sst, e);
            }
            sstBytes = sst.length();
            return sst;
        }

        @Override
        public void close() {
            iterator.close();
            readOptions.close();
            lease.close();
        }
    }
}
