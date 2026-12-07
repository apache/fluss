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

package org.apache.fluss.client.table.scanner.batch;

import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.SchemaGetter;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.rocksdb.RocksDBHandle;
import org.apache.fluss.rocksdb.RocksIteratorWrapper;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.encode.KeyExcludedValueCodec;
import org.apache.fluss.row.encode.KvKeyLayout;
import org.apache.fluss.row.encode.KvValueEncoding;
import org.apache.fluss.row.encode.KvValueLayout;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.CloseableRegistry;
import org.apache.fluss.utils.IOUtils;
import org.apache.fluss.utils.SchemaUtil;

import io.github.fluss_contrib.rocksdb.ColumnFamilyOptions;
import io.github.fluss_contrib.rocksdb.DBOptions;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksIterator;
import io.github.fluss_contrib.rocksdb.Slice;
import io.github.fluss_contrib.rocksdb.Snapshot;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BiFunction;

/**
 * A reader to read kv snapshot files to {@link ScanRecord}s. It will return the {@link ScanRecord}s
 * as an iterator.
 */
@NotThreadSafe
class SnapshotFilesReader implements CloseableIterator<InternalRow> {

    private final int targetSchemaId;
    private final Schema targetSchema;
    private final SchemaGetter schemaGetter;
    private final BiFunction<byte[], byte[], BinaryValue> decodeValue;
    private final boolean keyExcluded;
    @Nullable private final int[] projectedFields;
    private RocksIteratorWrapper rocksIteratorWrapper;

    /**
     * A cache for schema projection mapping from source schema to target. Use HashMap here, because
     * SnapshotFilesReader is used in single thread only.
     */
    private final Map<Short, int[]> schemaProjectionCache = new HashMap<>();

    private Snapshot snapshot;
    private RocksDBHandle rocksDBHandle;
    private boolean isClose = false;

    private final CloseableRegistry closeableRegistry;

    SnapshotFilesReader(
            TableInfo tableInfo,
            SchemaGetter schemaGetter,
            Path rocksDbPath,
            @Nullable int[] projectedFields)
            throws IOException {
        this.targetSchemaId = tableInfo.getSchemaId();
        this.targetSchema = tableInfo.getSchema();
        this.schemaGetter = schemaGetter;
        KvFormat kvFormat = tableInfo.getTableConfig().getKvFormat();
        KvKeyLayout kvKeyLayout = tableInfo.getTableConfig().getKvKeyLayout();
        this.keyExcluded =
                tableInfo.getTableConfig().getKvValueEncoding() == KvValueEncoding.KEY_EXCLUDED;
        if (keyExcluded) {
            KeyExcludedValueCodec.Decoder decoder =
                    new KeyExcludedValueCodec(tableInfo, schemaGetter).newDecoder();
            this.decodeValue =
                    (key, value) -> {
                        BinaryValue decoded = decoder.decode(key, value);
                        return new BinaryValue(decoded.schemaId, decoded.row.copy());
                    };
        } else {
            ValueDecoder decoder =
                    new ValueDecoder(
                            schemaGetter,
                            kvFormat,
                            KvValueLayout.fromTableConfig(tableInfo.getTableConfig()));
            this.decodeValue = (key, value) -> decoder.decodeValue(value);
        }
        this.projectedFields = projectedFields;
        closeableRegistry = new CloseableRegistry();
        try {
            initRocksDB(rocksDbPath);
            initRocksIterator(kvKeyLayout);
        } catch (Throwable t) {
            releaseSnapshot();
            // If anything goes wrong, clean up our stuff. If things went smoothly the
            // merging iterator is now responsible for closing the resources
            IOUtils.closeQuietly(closeableRegistry);
            throw new IOException("Error creating RocksDB snapshot reader.", t);
        }
    }

    private void initRocksDB(Path rocksDbPath) throws Exception {
        // create rocksdb
        DBOptions dbOptions = new DBOptions();
        closeableRegistry.registerCloseable(dbOptions::close);
        ColumnFamilyOptions columnFamilyOptions = new ColumnFamilyOptions();
        closeableRegistry.registerCloseable(columnFamilyOptions::close);

        rocksDBHandle =
                new RocksDBHandle(rocksDbPath.toFile(), dbOptions, columnFamilyOptions, true);
        closeableRegistry.registerCloseable(rocksDBHandle::close);
    }

    private void initRocksIterator(KvKeyLayout kvKeyLayout) throws IOException {
        // open a db
        rocksDBHandle.openDB();
        // get the snapshot
        RocksDB db = rocksDBHandle.getDb();
        snapshot = db.getSnapshot();
        closeableRegistry.registerCloseable(snapshot::close);

        // use the snapshot to read rocksdb
        byte[] exclusiveUpperBound = kvKeyLayout.dataUpperBound();
        Slice upperBound = null;
        if (exclusiveUpperBound != null) {
            upperBound = new Slice(exclusiveUpperBound);
            // The bound must outlive the iterator and its read options.
            closeableRegistry.registerCloseable(upperBound::close);
        }
        ReadOptions readOptions = new ReadOptions();
        closeableRegistry.registerCloseable(readOptions::close);
        readOptions.setSnapshot(snapshot);
        if (upperBound != null) {
            readOptions.setTotalOrderSeek(true).setIterateUpperBound(upperBound);
        }

        // get the iterator
        RocksIterator rocksIterator = db.newIterator(db.getDefaultColumnFamily(), readOptions);
        rocksIteratorWrapper = new RocksIteratorWrapper(rocksIterator);
        closeableRegistry.registerCloseable(rocksIteratorWrapper);

        // seek to first
        rocksIteratorWrapper.seekToFirst();
    }

    public void close() {
        if (isClose) {
            return;
        }

        releaseSnapshot();
        try {
            closeableRegistry.close();
        } catch (IOException e) {
            throw new FlussRuntimeException("Failed to close resources", e);
        }
        isClose = true;
    }

    private void releaseSnapshot() {
        if (snapshot != null && rocksDBHandle != null) {
            rocksDBHandle.getDb().releaseSnapshot(snapshot);
            snapshot = null;
        }
    }

    @Override
    public boolean hasNext() {
        return !isClose && rocksIteratorWrapper.isValid();
    }

    @Override
    public InternalRow next() {
        byte[] value = rocksIteratorWrapper.value();
        byte[] key = keyExcluded ? rocksIteratorWrapper.key() : null;
        rocksIteratorWrapper.next();
        BinaryValue originValue = decodeValue.apply(key, value);
        InternalRow originRow = originValue.row;
        if (targetSchemaId != originValue.schemaId) {
            int[] indexMapping =
                    schemaProjectionCache.computeIfAbsent(
                            originValue.schemaId,
                            sourceSchemaId ->
                                    SchemaUtil.getIndexMapping(
                                            schemaGetter.getSchema(sourceSchemaId), targetSchema));
            originRow = ProjectedRow.from(indexMapping).replaceRow(originRow);
        }

        if (projectedFields != null) {
            ProjectedRow projectedRow = ProjectedRow.from(projectedFields);
            projectedRow.replaceRow(originRow);
            return projectedRow;
        } else {
            return originRow;
        }
    }
}
