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

package org.apache.fluss.flink.source;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.FlussConnection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.lookup.Lookup;
import org.apache.fluss.client.table.FlussTable;
import org.apache.fluss.client.table.scanner.Scan;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.flink.utils.FlussRowToFlinkRowConverter;
import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.decode.CompactedRowDecoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.IOUtils;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.data.RowData;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** A bounded read pinned to the planned owner and index IDs. */
final class IndexSource
        implements Source<RowData, IndexSource.Split, List<IndexSource.Split>>,
                ResultTypeQueryable<RowData> {
    private static final long serialVersionUID = 1L;
    private static final CompletableFuture<Void> AVAILABLE =
            CompletableFuture.completedFuture(null);
    private final Configuration config;
    private final TablePath path;
    private final String name;
    private final long ownerId;
    private final long indexId;
    private final int[] projection;
    @Nullable private final byte[] encodedLookupRow;
    private final long limit;
    private final TypeInformation<RowData> type;

    IndexSource(
            Configuration config,
            IndexTableInfo info,
            int[] projection,
            @Nullable byte[] encodedLookupRow,
            long limit,
            TypeInformation<RowData> type) {
        this.config = config;
        this.path = info.getTablePath();
        this.name = info.getIndexName();
        this.ownerId = info.getMainTableId();
        this.indexId = info.getTableId();
        this.projection = projection;
        this.encodedLookupRow = encodedLookupRow;
        this.limit = limit;
        this.type = type;
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return type;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    static DataType[] lookupKeyTypes(TableInfo index) {
        return index.getRowType()
                .project(index.getBucketKeys())
                .getFieldTypes()
                .toArray(new DataType[0]);
    }

    InternalRow decodeLookupRow(TableInfo index) {
        return new CompactedRowDecoder(lookupKeyTypes(index)).decode(encodedLookupRow);
    }

    private IndexTableInfo validate(Connection connection, Admin admin) {
        try {
            TableInfo owner = admin.getTableInfo(path).get();
            if (owner.getTableId() == ownerId) {
                IndexTableInfo index = IndexFlinkTableSource.resolve(connection, owner, name);
                if (index.getTableId() == indexId) {
                    return index;
                }
            }
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    "Cannot resolve index " + name + " on " + path,
                    ExceptionUtils.stripExecutionException(e));
        }
        throw new FlussRuntimeException("Stale index " + name + " on " + path);
    }

    @Override
    public SplitEnumerator<Split, List<Split>> createEnumerator(
            SplitEnumeratorContext<Split> context) throws Exception {
        try (Connection connection = ConnectionFactory.createConnection(config);
                Admin admin = connection.getAdmin()) {
            return new Enumerator(context, splits(validate(connection, admin).getNumBuckets()));
        }
    }

    long getLimit() {
        return limit;
    }

    List<Split> splits(int buckets) {
        List<Split> splits = new ArrayList<>();
        if (limit != 0) {
            if (encodedLookupRow != null) {
                splits.add(new IndexLookupSplit());
            } else {
                for (int bucket = 0; bucket < buckets; bucket++) {
                    splits.add(new IndexBucketSplit(bucket));
                }
            }
        }
        return splits;
    }

    @Override
    public SplitEnumerator<Split, List<Split>> restoreEnumerator(
            SplitEnumeratorContext<Split> context, List<Split> checkpoint) throws Exception {
        try (Connection connection = ConnectionFactory.createConnection(config);
                Admin admin = connection.getAdmin()) {
            validate(connection, admin);
            return new Enumerator(context, checkpoint);
        }
    }

    @Override
    public SourceReader<RowData, Split> createReader(SourceReaderContext context) {
        return new Reader(context);
    }

    abstract static class Split implements SourceSplit {
        long position;

        abstract Split copy();
    }

    static final class IndexLookupSplit extends Split {
        @Override
        public String splitId() {
            return "lookup";
        }

        @Override
        Split copy() {
            Split copy = new IndexLookupSplit();
            copy.position = position;
            return copy;
        }
    }

    static final class IndexBucketSplit extends Split {
        final int bucket;

        IndexBucketSplit(int bucket) {
            this.bucket = bucket;
        }

        @Override
        public String splitId() {
            return "bucket-" + bucket;
        }

        @Override
        Split copy() {
            Split copy = new IndexBucketSplit(bucket);
            copy.position = position;
            return copy;
        }
    }

    private static final class Enumerator implements SplitEnumerator<Split, List<Split>> {
        private final SplitEnumeratorContext<Split> context;
        private final Deque<Split> pending;

        private Enumerator(SplitEnumeratorContext<Split> context, List<Split> splits) {
            this.context = context;
            this.pending = new ArrayDeque<>(splits);
        }

        @Override
        public void start() {}

        @Override
        public void addReader(int subtaskId) {}

        @Override
        public void handleSplitRequest(int subtaskId, @Nullable String hostname) {
            if (pending.isEmpty()) {
                context.signalNoMoreSplits(subtaskId);
            } else {
                context.assignSplit(pending.remove(), subtaskId);
            }
        }

        @Override
        public void addSplitsBack(List<Split> splits, int subtaskId) {
            pending.addAll(splits);
        }

        @Override
        public List<Split> snapshotState(long checkpointId) {
            return new ArrayList<>(pending);
        }

        @Override
        public void close() {}
    }

    private interface IndexSplitReader extends AutoCloseable {
        /** Returns the next batch, or null when this split is exhausted. */
        @Nullable
        CloseableIterator<InternalRow> readBatch() throws Exception;
    }

    private final class LookupSplitReader implements IndexSplitReader {
        private final FlussTable table;
        private boolean consumed;

        private LookupSplitReader(FlussTable table) {
            this.table = table;
        }

        @Override
        @Nullable
        public CloseableIterator<InternalRow> readBatch() throws Exception {
            if (consumed) {
                return null;
            }
            TableInfo info = table.getTableInfo();
            Lookup lookup = table.newLookup();
            if (!info.getBucketKeys().equals(info.getPhysicalPrimaryKeys())) {
                lookup = lookup.lookupBy(info.getBucketKeys());
            }
            consumed = true;
            ProjectedRow projected = ProjectedRow.from(projection);
            return CloseableIterator.wrap(
                    lookup
                            .createLookuper()
                            .lookup(decodeLookupRow(info))
                            .get()
                            .getRowList()
                            .stream()
                            .<InternalRow>map(projected::replaceRow)
                            .iterator());
        }

        @Override
        public void close() {}
    }

    private final class BucketSplitReader implements IndexSplitReader {
        private final BatchScanner scanner;

        private BucketSplitReader(FlussTable table, int bucket) throws Exception {
            Scan scan = table.newScan().project(projection);
            if (limit > 0) {
                scan = scan.limit((int) Math.min(Integer.MAX_VALUE, limit));
            }
            scanner = scan.createBatchScanner(new TableBucket(indexId, bucket));
        }

        @Override
        @Nullable
        public CloseableIterator<InternalRow> readBatch() throws Exception {
            return scanner.pollBatch(Duration.ofMillis(100));
        }

        @Override
        public void close() throws Exception {
            scanner.close();
        }
    }

    private final class Reader implements SourceReader<RowData, Split> {
        private final SourceReaderContext context;
        private final Deque<Split> pending = new ArrayDeque<>();
        private CompletableFuture<Void> available = new CompletableFuture<>();
        private boolean finished;
        private FlussConnection connection;
        private Admin admin;
        private FlussTable table;
        private FlussRowToFlinkRowConverter converter;
        private IndexSplitReader splitReader;
        private CloseableIterator<InternalRow> rows;
        private long skip;

        private Reader(SourceReaderContext context) {
            this.context = context;
        }

        @Override
        public void start() {
            try {
                connection = (FlussConnection) ConnectionFactory.createConnection(config);
                admin = connection.getAdmin();
                IndexTableInfo info = validate(connection, admin);
                table = new FlussTable(connection, path, info);
                converter = new FlussRowToFlinkRowConverter(info.getRowType().project(projection));
                requestSplitIfNeeded();
            } catch (RuntimeException | Error e) {
                IOUtils.closeQuietly(table);
                IOUtils.closeQuietly(admin);
                IOUtils.closeQuietly(connection);
                clearResources();
                throw e;
            }
        }

        private void requestSplitIfNeeded() {
            if (pending.isEmpty() && !finished) {
                available = new CompletableFuture<>();
                context.sendSplitRequest();
            }
        }

        @Override
        public InputStatus pollNext(ReaderOutput<RowData> output) throws Exception {
            Split split = pending.peek();
            if (split == null) {
                return finished ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE;
            }
            if (splitReader == null) {
                skip = split.position;
                splitReader =
                        split instanceof IndexLookupSplit
                                ? new LookupSplitReader(table)
                                : new BucketSplitReader(table, ((IndexBucketSplit) split).bucket);
            }
            if (rows == null || !rows.hasNext()) {
                if (rows != null) {
                    rows.close();
                    rows = null;
                }
                rows = splitReader.readBatch();
                if (rows == null) {
                    splitReader.close();
                    splitReader = null;
                    pending.remove();
                    requestSplitIfNeeded();
                }
                return InputStatus.MORE_AVAILABLE;
            }
            InternalRow row = rows.next();
            if (skip > 0) {
                skip--;
            } else {
                output.collect(converter.toFlinkRowData(row));
                split.position++;
            }
            return InputStatus.MORE_AVAILABLE;
        }

        @Override
        public List<Split> snapshotState(long checkpointId) {
            List<Split> result = new ArrayList<>();
            pending.forEach(split -> result.add(split.copy()));
            return result;
        }

        @Override
        public CompletableFuture<Void> isAvailable() {
            return !pending.isEmpty() || finished ? AVAILABLE : available;
        }

        @Override
        public void addSplits(List<Split> splits) {
            pending.addAll(splits);
            available.complete(null);
        }

        @Override
        public void notifyNoMoreSplits() {
            finished = true;
            available.complete(null);
        }

        @Override
        public void close() throws Exception {
            try {
                IOUtils.closeAll(rows, splitReader, table, admin, connection);
            } finally {
                clearResources();
            }
        }

        private void clearResources() {
            rows = null;
            splitReader = null;
            table = null;
            admin = null;
            connection = null;
        }
    }

    @Override
    public SimpleVersionedSerializer<Split> getSplitSerializer() {
        return new SplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<List<Split>> getEnumeratorCheckpointSerializer() {
        return new StateSerializer();
    }

    private static final class SplitSerializer implements SimpleVersionedSerializer<Split> {
        private static final int LOOKUP_SPLIT_MARKER = -1;
        private static final int SIZE = Integer.BYTES + Long.BYTES;

        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(Split split) {
            int bucket =
                    split instanceof IndexLookupSplit
                            ? LOOKUP_SPLIT_MARKER
                            : ((IndexBucketSplit) split).bucket;
            return ByteBuffer.allocate(SIZE).putInt(bucket).putLong(split.position).array();
        }

        @Override
        public Split deserialize(int version, byte[] bytes) throws IOException {
            if (version != 1 || bytes.length != SIZE) {
                throw new IOException("Invalid index split");
            }
            ByteBuffer input = ByteBuffer.wrap(bytes);
            int bucket = input.getInt();
            Split split =
                    bucket == LOOKUP_SPLIT_MARKER
                            ? new IndexLookupSplit()
                            : new IndexBucketSplit(bucket);
            split.position = input.getLong();
            return split;
        }
    }

    private static final class StateSerializer implements SimpleVersionedSerializer<List<Split>> {
        private final SplitSerializer serializer = new SplitSerializer();

        @Override
        public int getVersion() {
            return serializer.getVersion();
        }

        @Override
        public byte[] serialize(List<Split> splits) {
            ByteBuffer buffer = ByteBuffer.allocate(splits.size() * SplitSerializer.SIZE);
            splits.forEach(split -> buffer.put(serializer.serialize(split)));
            return buffer.array();
        }

        @Override
        public List<Split> deserialize(int version, byte[] bytes) throws IOException {
            if (version != getVersion() || bytes.length % SplitSerializer.SIZE != 0) {
                throw new IOException("Invalid index enumerator state");
            }
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            List<Split> splits = new ArrayList<>();
            byte[] data = new byte[SplitSerializer.SIZE];
            while (buffer.hasRemaining()) {
                buffer.get(data);
                splits.add(serializer.deserialize(version, data));
            }
            return splits;
        }
    }
}
