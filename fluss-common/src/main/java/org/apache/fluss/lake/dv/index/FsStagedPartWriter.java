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

import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.dv.FilePos;
import org.apache.fluss.lake.dv.index.PositionIndexStore.BucketPart;
import org.apache.fluss.lake.dv.index.PositionIndexStore.StagedPartWriter;

import java.io.File;
import java.io.IOException;

/**
 * Writes a staged bucket part. Deletes are stored as empty values, which no encoded position is,
 * because publishing reads the staged SSTs back and RocksDB's SST reader skips tombstones.
 */
final class FsStagedPartWriter implements StagedPartWriter {
    private static final byte[] DELETED = new byte[0];

    private final SstPartWriter ssts;

    FsStagedPartWriter(File localDir, FsPath dir, String namePrefix) {
        this.ssts = new SstPartWriter(localDir, dir, namePrefix);
    }

    @Override
    public void put(byte[] key, FilePos pos) throws IOException {
        ssts.put(key, pos.encode());
    }

    @Override
    public void delete(byte[] key) throws IOException {
        ssts.put(key, DELETED);
    }

    @Override
    public BucketPart finish() throws IOException {
        return ssts.finish();
    }

    @Override
    public void close() {
        ssts.close();
    }
}
