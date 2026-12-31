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

import org.apache.fluss.lake.deletionvectors.FilePos;

import io.github.fluss_contrib.rocksdb.EnvOptions;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.SstFileReader;
import io.github.fluss_contrib.rocksdb.SstFileReaderIterator;
import io.github.fluss_contrib.rocksdb.SstFileWriter;

import java.io.File;
import java.io.IOException;
import java.util.Map;

/**
 * Rewrites the staged SSTs of a bucket into the SSTs of a delta when the delta publishes them.
 * Every position gets the new id of its data file, and every deleted key becomes a tombstone.
 */
final class StagedSstRewriter {

    private StagedSstRewriter() {}

    /**
     * Rewrites the staged SST {@code source} into {@code target}, with file ids from {@code
     * newIds}.
     */
    static void rewrite(File source, File target, Map<Long, Long> newIds) throws IOException {
        try (Options options = new Options();
                EnvOptions envOptions = new EnvOptions();
                SstFileReader reader = new SstFileReader(options);
                ReadOptions readOptions = new ReadOptions();
                SstFileWriter writer = new SstFileWriter(envOptions, options)) {
            reader.open(source.getPath());
            writer.open(target.getPath());
            try (SstFileReaderIterator it = reader.newIterator(readOptions)) {
                for (it.seekToFirst(); it.isValid(); it.next()) {
                    byte[] key = it.key();
                    byte[] value = it.value();
                    if (value.length == 0) {
                        writer.delete(key);
                    } else {
                        FilePos pos = FilePos.decode(value);
                        Long id = newIds.get(pos.getFileId());
                        if (id == null) {
                            throw new IOException(
                                    String.format(
                                            "Cannot rewrite %s: file id %s has no data file.",
                                            source, pos.getFileId()));
                        }
                        writer.put(key, new FilePos(id, pos.getRowPosition()).encode());
                    }
                }
                it.status();
            }
            writer.finish();
        } catch (RocksDBException e) {
            throw new IOException("Failed to rewrite the staged index SST " + source, e);
        }
    }
}
