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
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.LocalBucketDelta;

import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.IngestExternalFileOptions;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * The local copy of a bucket's position index, which maps each key to the data file and row
 * position of its row in a lake snapshot. Ingesting the index delta of the next snapshot moves it
 * to that snapshot.
 */
@NotThreadSafe
final class PositionIndex implements Closeable {

    private final RocksDBInstance rocksDB;
    private final Map<Long, String> dataFileNamesById = new HashMap<>();

    private PositionIndex(RocksDBInstance rocksDB) {
        this.rocksDB = rocksDB;
    }

    /** Opens the index of an empty lake in {@code dir}; see {@link RocksDBInstance#openEmpty}. */
    static PositionIndex open(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        return new PositionIndex(RocksDBInstance.openEmpty(dir, blockCache, writeBufferManager));
    }

    void ingest(LocalBucketDelta delta) throws IOException {
        if (!delta.getLocalSsts().isEmpty()) {
            try (IngestExternalFileOptions options =
                    new IngestExternalFileOptions().setMoveFiles(true)) {
                rocksDB.db().ingestExternalFile(rocksDB.cfHandle(), delta.getLocalSsts(), options);
            } catch (RocksDBException e) {
                throw new IOException("Failed to ingest an index delta", e);
            }
        }
        if (!delta.getRemovedFiles().isEmpty()) {
            dataFileNamesById.values().removeAll(new HashSet<>(delta.getRemovedFiles()));
        }
        dataFileNamesById.putAll(delta.getAddedFiles());
    }

    /**
     * Returns the rows of {@code keys}, by data file. It throws if a key has none, as its outdated
     * row would stay visible in the lake.
     */
    Map<String, Roaring64Bitmap> lookup(List<byte[]> keys) throws IOException {
        if (keys.isEmpty()) {
            return Collections.emptyMap();
        }
        List<byte[]> values;
        try {
            values = rocksDB.db().multiGetAsList(keys);
        } catch (RocksDBException e) {
            throw new IOException("Failed to look up row positions", e);
        }
        Map<String, Roaring64Bitmap> rows = new HashMap<>();
        for (byte[] value : values) {
            checkState(value != null, "The position index has no row for a key in the lake.");
            FilePos position = FilePos.decode(value);
            String dataFile = dataFileNamesById.get(position.getFileId());
            checkState(
                    dataFile != null,
                    "The position index has no data file with id %s.",
                    position.getFileId());
            rows.computeIfAbsent(dataFile, file -> new Roaring64Bitmap())
                    .addLong(position.getRowPosition());
        }
        return rows;
    }

    @Override
    public void close() {
        rocksDB.close();
    }
}
