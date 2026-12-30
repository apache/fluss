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

import org.apache.fluss.rocksdb.RocksDBHandle;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;

import io.github.fluss_contrib.rocksdb.BlockBasedTableConfig;
import io.github.fluss_contrib.rocksdb.Cache;
import io.github.fluss_contrib.rocksdb.ColumnFamilyHandle;
import io.github.fluss_contrib.rocksdb.ColumnFamilyOptions;
import io.github.fluss_contrib.rocksdb.CompressionType;
import io.github.fluss_contrib.rocksdb.DBOptions;
import io.github.fluss_contrib.rocksdb.LRUCache;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.WriteBufferManager;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

/**
 * A RocksDB instance in a local directory, with its configuration and native resources. It never
 * reuses files that an earlier leader left on this server, since the log and the remote position
 * index have everything they hold.
 */
final class RocksDBInstance implements Closeable {

    private static final int MAX_OPEN_FILES = 64;
    private static final long WRITE_BUFFER_BYTES = 4L << 20;
    private static final long OWN_BLOCK_CACHE_BYTES = 8L << 20;

    private final File dir;

    // set as they are allocated, so that a failed open closes what it has
    private DBOptions dbOptions;
    private ColumnFamilyOptions cfOptions;
    private Cache blockCache;
    @Nullable private Cache ownBlockCache;
    private RocksDBHandle handle;

    private RocksDBInstance(File dir) {
        this.dir = dir;
    }

    /**
     * Opens an empty instance in {@code dir}, whose files it deletes, using the KV tablet's block
     * cache and write buffer manager if given.
     */
    static RocksDBInstance openEmpty(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        FileUtils.deleteDirectory(dir);
        Files.createDirectories(dir.toPath());
        return open(dir, true, blockCache, writeBufferManager);
    }

    /** Opens the RocksDB checkpoint in {@code dir}; see {@link #openEmpty}. */
    static RocksDBInstance openCheckpoint(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        return open(dir, false, blockCache, writeBufferManager);
    }

    private static RocksDBInstance open(
            File dir,
            boolean createIfMissing,
            @Nullable Cache blockCache,
            @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        RocksDBInstance instance = new RocksDBInstance(dir);
        try {
            instance.openDB(createIfMissing, blockCache, writeBufferManager);
            return instance;
        } catch (Throwable t) {
            instance.close();
            throw t;
        }
    }

    private void openDB(
            boolean createIfMissing,
            @Nullable Cache sharedBlockCache,
            @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        dbOptions = new DBOptions();
        dbOptions
                .setCreateIfMissing(createIfMissing)
                .setMaxOpenFiles(MAX_OPEN_FILES)
                .setKeepLogFileNum(2)
                .setMaxLogFileSize(1 << 20);
        if (writeBufferManager != null) {
            dbOptions.setWriteBufferManager(writeBufferManager);
        }
        if (sharedBlockCache == null) {
            ownBlockCache = new LRUCache(OWN_BLOCK_CACHE_BYTES);
        }
        blockCache = sharedBlockCache != null ? sharedBlockCache : ownBlockCache;
        // LZ4 as in the KV. No bloom filter: pending deletes are read by offset ranges, and
        // lookups in the position index find their keys.
        cfOptions = new ColumnFamilyOptions();
        cfOptions
                .setWriteBufferSize(WRITE_BUFFER_BYTES)
                .setMaxWriteBufferNumber(2)
                .setCompressionType(CompressionType.LZ4_COMPRESSION)
                .setTableFormatConfig(
                        new BlockBasedTableConfig()
                                .setBlockCache(blockCache)
                                .setCacheIndexAndFilterBlocks(true)
                                .setCacheIndexAndFilterBlocksWithHighPriority(true));
        handle = new RocksDBHandle(dir, dbOptions, cfOptions);
        handle.openDB();
    }

    RocksDB db() {
        return handle.getDb();
    }

    ColumnFamilyHandle cfHandle() {
        return handle.getDefaultColumnFamilyHandle();
    }

    Cache blockCache() {
        return blockCache;
    }

    /** Closes the instance and deletes its files. */
    @Override
    public void close() {
        // the database before the options and the cache it uses
        IOUtils.closeQuietly(handle);
        IOUtils.closeQuietly(cfOptions);
        IOUtils.closeQuietly(dbOptions);
        IOUtils.closeQuietly(ownBlockCache);
        FileUtils.deleteDirectoryQuietly(dir);
    }
}
