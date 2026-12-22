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
 * A local RocksDB for deletion vector state. It opens empty, since the log and the remote position
 * index have everything it holds.
 */
final class DeletionVectorRocksDB implements Closeable {

    private static final int MAX_OPEN_FILES = 64;
    private static final long WRITE_BUFFER_BYTES = 4L << 20;
    private static final long OWN_BLOCK_CACHE_BYTES = 8L << 20;

    private final RocksDBHandle handle;
    private final DBOptions dbOptions;
    private final Cache blockCache;
    private final boolean ownsBlockCache;

    private DeletionVectorRocksDB(
            RocksDBHandle handle, DBOptions dbOptions, Cache blockCache, boolean ownsBlockCache) {
        this.handle = handle;
        this.dbOptions = dbOptions;
        this.blockCache = blockCache;
        this.ownsBlockCache = ownsBlockCache;
    }

    /**
     * Opens an empty RocksDB in {@code dir}, using the KV tablet's block cache and write buffer
     * manager if given.
     */
    static DeletionVectorRocksDB open(
            File dir, @Nullable Cache blockCache, @Nullable WriteBufferManager writeBufferManager)
            throws IOException {
        FileUtils.deleteDirectory(dir);
        Files.createDirectories(dir.toPath());
        DBOptions dbOptions =
                new DBOptions()
                        .setCreateIfMissing(true)
                        .setMaxOpenFiles(MAX_OPEN_FILES)
                        .setKeepLogFileNum(2)
                        .setMaxLogFileSize(1 << 20);
        if (writeBufferManager != null) {
            dbOptions.setWriteBufferManager(writeBufferManager);
        }
        boolean ownsBlockCache = blockCache == null;
        Cache cache = ownsBlockCache ? new LRUCache(OWN_BLOCK_CACHE_BYTES) : blockCache;
        // LZ4 as in the KV. No bloom filter: pending deletes are read by offset ranges, and
        // lookups in the position index find their keys.
        ColumnFamilyOptions cfOptions =
                new ColumnFamilyOptions()
                        .setWriteBufferSize(WRITE_BUFFER_BYTES)
                        .setMaxWriteBufferNumber(2)
                        .setCompressionType(CompressionType.LZ4_COMPRESSION)
                        .setTableFormatConfig(
                                new BlockBasedTableConfig()
                                        .setBlockCache(cache)
                                        .setCacheIndexAndFilterBlocks(true)
                                        .setCacheIndexAndFilterBlocksWithHighPriority(true));
        DeletionVectorRocksDB rocksDB =
                new DeletionVectorRocksDB(
                        new RocksDBHandle(dir, dbOptions, cfOptions),
                        dbOptions,
                        cache,
                        ownsBlockCache);
        try {
            rocksDB.handle.openDB();
            return rocksDB;
        } catch (IOException e) {
            rocksDB.close();
            throw new IOException("Failed to open the RocksDB at " + dir, e);
        }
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

    @Override
    public void close() {
        handle.close();
        dbOptions.close();
        if (ownsBlockCache) {
            blockCache.close();
        }
    }
}
