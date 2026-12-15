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

package org.apache.fluss.lake.dv.index;

import org.apache.fluss.lake.dv.FilePos;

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

/** Publishes the staged SSTs of the position index store with new file ids. */
final class IndexSsts {

    /**
     * Copies a staged SST into an index SST. Deletes become tombstones, and every position gets the
     * new id of its data file.
     */
    static void publishSst(File source, File target, Map<Long, Long> newIds) throws IOException {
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
                        Long id = newIds.get(pos.fileId());
                        if (id == null) {
                            throw new IOException(
                                    "Cannot publish "
                                            + source
                                            + ": no new id for file id "
                                            + pos.fileId());
                        }
                        writer.put(key, new FilePos(id, pos.rowPosition()).encode());
                    }
                }
                it.status();
            }
            writer.finish();
        } catch (RocksDBException e) {
            throw new IOException("Failed to publish the staged index SST " + source, e);
        }
    }

    private IndexSsts() {}
}
