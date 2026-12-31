/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.index.RowPosPartitionManifest.SstFileEntry;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.UnsignedBytes;
import org.apache.fluss.utils.FileUtils;

import io.github.fluss_contrib.rocksdb.EnvOptions;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.SstFileWriter;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.fs.utils.FileSystemUtils.copyFromLocal;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Writes the entries of a bucket's index part into SSTs of at most {@link #MAX_ENTRIES_PER_SST}
 * entries each, and starts a new SST when one is full. Each SST is stored once it is full, so local
 * disk holds at most one SST at a time.
 *
 * <p>Keys must be strictly ascending in unsigned byte order across all puts and deletes, also from
 * one SST to the next. RocksDB checks the order within an SST, and this writer checks it where an
 * SST starts.
 */
final class RollingSstWriter implements Closeable {

    static final int MAX_ENTRIES_PER_SST = 1_000_000;

    private final File localDir;
    private final FsPath dir;
    private final int maxEntriesPerSst;
    private final List<SstFileEntry> stored = new ArrayList<>();

    @Nullable private EnvOptions envOptions;
    @Nullable private Options options;
    @Nullable private SstFileWriter writer;
    @Nullable private File file;
    // the last key of the last stored SST, which the first key of the next SST must be above
    @Nullable private byte[] lastStoredKey;
    private int entries;
    private boolean closed;

    RollingSstWriter(File localDir, FsPath dir) {
        this(localDir, dir, MAX_ENTRIES_PER_SST);
    }

    @VisibleForTesting
    RollingSstWriter(File localDir, FsPath dir, int maxEntriesPerSst) {
        this.localDir = localDir;
        this.dir = dir;
        this.maxEntriesPerSst = maxEntriesPerSst;
    }

    void put(byte[] key, byte[] value) throws IOException {
        try {
            current(key).put(key, value);
        } catch (RocksDBException e) {
            throw new IOException("Failed to write an index SST in " + localDir, e);
        }
        afterWrite(key);
    }

    void delete(byte[] key) throws IOException {
        try {
            current(key).delete(key);
        } catch (RocksDBException e) {
            throw new IOException("Failed to write an index SST in " + localDir, e);
        }
        afterWrite(key);
    }

    /** Stores the remaining entries and returns the stored SSTs, in key order. */
    List<SstFileEntry> finish() throws IOException {
        try {
            if (writer != null) {
                storeCurrent();
            }
            return new ArrayList<>(stored);
        } finally {
            close();
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (writer != null) {
            writer.close();
            writer = null;
        }
        if (options != null) {
            options.close();
            envOptions.close();
        }
        FileUtils.deleteDirectoryQuietly(localDir);
    }

    private SstFileWriter current(byte[] key) throws RocksDBException {
        if (closed) {
            throw new IllegalStateException("The index SST writer is closed.");
        }
        if (writer == null) {
            checkArgument(
                    lastStoredKey == null
                            || UnsignedBytes.lexicographicalComparator().compare(key, lastStoredKey)
                                    > 0,
                    "Index keys must be strictly ascending, also from one SST to the next.");
            if (options == null) {
                envOptions = new EnvOptions();
                options = new Options();
            }
            file = new File(localDir, "sst_" + stored.size() + ".sst");
            writer = new SstFileWriter(envOptions, options);
            writer.open(file.getPath());
        }
        return writer;
    }

    private void afterWrite(byte[] key) throws IOException {
        if (++entries == maxEntriesPerSst) {
            lastStoredKey = key.clone();
            storeCurrent();
        }
    }

    private void storeCurrent() throws IOException {
        SstFileWriter w = writer;
        File f = file;
        writer = null;
        file = null;
        entries = 0;
        try {
            w.finish();
        } catch (RocksDBException e) {
            throw new IOException("Failed to write the index SST " + f, e);
        } finally {
            w.close();
        }
        copyFromLocal(f, new FsPath(dir, f.getName()));
        stored.add(new SstFileEntry(f.getName(), f.length()));
        Files.delete(f.toPath());
    }
}
