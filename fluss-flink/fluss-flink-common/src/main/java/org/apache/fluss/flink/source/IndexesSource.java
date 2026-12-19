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
import org.apache.fluss.cluster.IndexMetadata;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.ExceptionUtils;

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
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.utils.Preconditions.checkState;

/** Bounded single-split scan of a table's current index declarations. */
final class IndexesSource
        implements Source<RowData, IndexesSource.MetadataSplit, IndexesSource.EnumeratorState>,
                ResultTypeQueryable<RowData> {

    private static final long serialVersionUID = 1L;
    private static final CompletableFuture<Void> AVAILABLE =
            CompletableFuture.completedFuture(null);

    private final TablePath path;
    private final Configuration config;
    private final TypeInformation<RowData> producedType;

    IndexesSource(TablePath path, Configuration config, TypeInformation<RowData> producedType) {
        this.path = path;
        this.config = config;
        this.producedType = producedType;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public SplitEnumerator<MetadataSplit, EnumeratorState> createEnumerator(
            SplitEnumeratorContext<MetadataSplit> enumContext) {
        return new MetadataEnumerator(enumContext, new MetadataSplit(0));
    }

    @Override
    public SplitEnumerator<MetadataSplit, EnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<MetadataSplit> enumContext, EnumeratorState checkpoint) {
        return new MetadataEnumerator(enumContext, checkpoint.pendingSplit);
    }

    @Override
    public SimpleVersionedSerializer<MetadataSplit> getSplitSerializer() {
        return new MetadataSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<EnumeratorState> getEnumeratorCheckpointSerializer() {
        return new EnumeratorStateSerializer();
    }

    @Override
    public SourceReader<RowData, MetadataSplit> createReader(SourceReaderContext readerContext) {
        return new MetadataReader();
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return producedType;
    }

    private List<RowData> load() {
        try (Connection connection = ConnectionFactory.createConnection(config);
                Admin admin = connection.getAdmin()) {
            TableInfo owner = admin.getTableInfo(path).get();
            List<RowData> rows = new ArrayList<>();
            for (Schema.Index index : owner.getSchema().getIndexes()) {
                IndexMetadata metadata =
                        ((FlussConnection) connection)
                                .getMetadataUpdater()
                                .resolveIndexMetadata(
                                        path, owner.getTableId(), index.getIndexName());
                rows.add(toRowData(index, metadata));
            }
            return rows;
        } catch (Exception e) {
            throw new FlussRuntimeException(
                    "Failed to list indexes for " + path,
                    ExceptionUtils.stripExecutionException(e));
        }
    }

    static RowData toRowData(Schema.Index index, IndexMetadata metadata) {
        return GenericRowData.of(
                StringData.fromString(index.getIndexName()),
                StringData.fromString(index.getIndexType().name()),
                new GenericArrayData(
                        index.getColumnNames().stream()
                                .map(StringData::fromString)
                                .toArray(StringData[]::new)),
                StringData.fromString(index.getVisibility().name()),
                metadata.getBucketCount(),
                metadata.getIndexTableId());
    }

    static final class MetadataSplit implements SourceSplit, Serializable {

        private static final long serialVersionUID = 1L;

        private int nextRow;

        MetadataSplit(int nextRow) {
            this.nextRow = nextRow;
        }

        @Override
        public String splitId() {
            return "indexes";
        }

        private void advance() {
            nextRow++;
        }
    }

    static final class EnumeratorState implements Serializable {

        private static final long serialVersionUID = 1L;

        @Nullable private final MetadataSplit pendingSplit;

        private EnumeratorState(@Nullable MetadataSplit pendingSplit) {
            this.pendingSplit = pendingSplit;
        }
    }

    private static final class MetadataEnumerator
            implements SplitEnumerator<MetadataSplit, EnumeratorState> {

        private final SplitEnumeratorContext<MetadataSplit> enumContext;
        @Nullable private MetadataSplit pendingSplit;

        private MetadataEnumerator(
                SplitEnumeratorContext<MetadataSplit> enumContext,
                @Nullable MetadataSplit pendingSplit) {
            this.enumContext = enumContext;
            this.pendingSplit = pendingSplit;
        }

        @Override
        public void start() {}

        @Override
        public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
            assignSplitOrSignalFinished(subtaskId);
        }

        @Override
        public void addSplitsBack(List<MetadataSplit> splits, int subtaskId) {
            checkState(pendingSplit == null, "A metadata split is already pending.");
            checkState(splits.size() == 1, "Expected one metadata split to be returned.");
            pendingSplit = splits.get(0);
        }

        @Override
        public void addReader(int subtaskId) {
            assignSplitOrSignalFinished(subtaskId);
        }

        @Override
        public EnumeratorState snapshotState(long checkpointId) {
            return new EnumeratorState(pendingSplit);
        }

        @Override
        public void close() {}

        private void assignSplitOrSignalFinished(int subtaskId) {
            if (pendingSplit != null) {
                enumContext.assignSplit(pendingSplit, subtaskId);
                pendingSplit = null;
            }
            enumContext.signalNoMoreSplits(subtaskId);
        }
    }

    private final class MetadataReader implements SourceReader<RowData, MetadataSplit> {

        @Nullable private MetadataSplit currentSplit;
        @Nullable private List<RowData> rows;
        private CompletableFuture<Void> availability = new CompletableFuture<>();
        private boolean noMoreSplits;

        @Override
        public void start() {}

        @Override
        public InputStatus pollNext(ReaderOutput<RowData> output) {
            if (currentSplit != null) {
                if (rows == null) {
                    rows = load();
                }
                if (currentSplit.nextRow < rows.size()) {
                    output.collect(rows.get(currentSplit.nextRow));
                    currentSplit.advance();
                    return InputStatus.MORE_AVAILABLE;
                }
                currentSplit = null;
                rows = null;
                if (!noMoreSplits) {
                    availability = new CompletableFuture<>();
                }
            }
            return noMoreSplits ? InputStatus.END_OF_INPUT : InputStatus.NOTHING_AVAILABLE;
        }

        @Override
        public List<MetadataSplit> snapshotState(long checkpointId) {
            return currentSplit == null
                    ? Collections.emptyList()
                    : Collections.singletonList(new MetadataSplit(currentSplit.nextRow));
        }

        @Override
        public CompletableFuture<Void> isAvailable() {
            return currentSplit != null || noMoreSplits ? AVAILABLE : availability;
        }

        @Override
        public void addSplits(List<MetadataSplit> splits) {
            checkState(currentSplit == null, "A metadata split is already being read.");
            checkState(splits.size() == 1, "Expected exactly one metadata split.");
            currentSplit = splits.get(0);
            availability.complete(null);
        }

        @Override
        public void notifyNoMoreSplits() {
            noMoreSplits = true;
            availability.complete(null);
        }

        @Override
        public void close() {}
    }

    private static final class MetadataSplitSerializer
            implements SimpleVersionedSerializer<MetadataSplit> {

        private static final int VERSION = 1;

        @Override
        public int getVersion() {
            return VERSION;
        }

        @Override
        public byte[] serialize(MetadataSplit split) {
            return ByteBuffer.allocate(Integer.BYTES).putInt(split.nextRow).array();
        }

        @Override
        public MetadataSplit deserialize(int version, byte[] serialized) throws IOException {
            checkVersion(version);
            return new MetadataSplit(ByteBuffer.wrap(serialized).getInt());
        }
    }

    private static final class EnumeratorStateSerializer
            implements SimpleVersionedSerializer<EnumeratorState> {

        private static final int VERSION = 1;

        @Override
        public int getVersion() {
            return VERSION;
        }

        @Override
        public byte[] serialize(EnumeratorState state) {
            if (state.pendingSplit == null) {
                return new byte[] {0};
            }
            return ByteBuffer.allocate(1 + Integer.BYTES)
                    .put((byte) 1)
                    .putInt(state.pendingSplit.nextRow)
                    .array();
        }

        @Override
        public EnumeratorState deserialize(int version, byte[] serialized) throws IOException {
            checkVersion(version);
            ByteBuffer buffer = ByteBuffer.wrap(serialized);
            return buffer.get() == 0
                    ? new EnumeratorState(null)
                    : new EnumeratorState(new MetadataSplit(buffer.getInt()));
        }
    }

    private static void checkVersion(int version) throws IOException {
        if (version != 1) {
            throw new IOException("Unsupported metadata source serializer version: " + version);
        }
    }
}
