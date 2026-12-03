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

package org.apache.fluss.server.kv.wal;

import org.apache.fluss.memory.ManagedPagedOutputView;
import org.apache.fluss.memory.MemorySegmentPool;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.MemoryLogRecordsCompactedBuilder;
import org.apache.fluss.record.bytesview.BytesView;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.InternalRow.FieldGetter;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.row.encode.CompactedRowEncoder;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.Map;

/** A {@link WalBuilder} that builds a {@link MemoryLogRecords} with Compacted log format. */
public class CompactedWalBuilder implements WalBuilder {

    private final MemorySegmentPool memorySegmentPool;
    private final ManagedPagedOutputView outputView;
    private final MemoryLogRecordsCompactedBuilder recordsBuilder;

    private final RowEncoding dataEncoding;
    @Nullable private Map<KvNamespace, RowEncoding> systemEncodings;

    public CompactedWalBuilder(int schemaId, RowType rowType, MemorySegmentPool memorySegmentPool)
            throws IOException {
        this.memorySegmentPool = memorySegmentPool;
        this.outputView = new ManagedPagedOutputView(memorySegmentPool);
        // unlimited write size as we don't know the WAL size in advance
        this.recordsBuilder =
                MemoryLogRecordsCompactedBuilder.builder(
                        schemaId, Integer.MAX_VALUE, outputView, /*appendOnly*/ false);
        this.dataEncoding = new RowEncoding(rowType);
    }

    @Override
    public void append(ChangeType changeType, InternalRow row) throws Exception {
        recordsBuilder.append(
                changeType,
                row instanceof CompactedRow ? (CompactedRow) row : dataEncoding.encode(row, false));
    }

    public CompactedWalBuilder withNamespacedLayout() {
        recordsBuilder.withNamespacedLayout();
        return this;
    }

    public void append(KvNamespace namespace, ChangeType changeType, InternalRow row)
            throws Exception {
        if (namespace == KvNamespace.DATA && changeType != ChangeType.DELETE) {
            append(changeType, row);
            return;
        }
        RowEncoding encoding;
        if (namespace == KvNamespace.DATA) {
            encoding = dataEncoding;
        } else {
            if (systemEncodings == null) {
                systemEncodings = new EnumMap<>(KvNamespace.class);
            }
            encoding =
                    systemEncodings.computeIfAbsent(
                            namespace, ns -> new RowEncoding(ns.schema().getRowType()));
        }
        recordsBuilder.append(
                namespace, changeType, encoding.encode(row, changeType == ChangeType.DELETE));
    }

    private static final class RowEncoding {
        private final DataType[] fieldTypes;
        private final FieldGetter[] getters;
        private final CompactedRowEncoder rows;
        private CompactedRowEncoder deleteRows;

        private RowEncoding(RowType rowType) {
            fieldTypes = rowType.getChildren().toArray(new DataType[0]);
            getters = InternalRow.createFieldGetters(rowType);
            rows = new CompactedRowEncoder(fieldTypes);
        }

        private CompactedRow encode(InternalRow row, boolean keyOnlyDelete) {
            CompactedRowEncoder encoder = rows;
            if (keyOnlyDelete) {
                if (deleteRows == null) {
                    deleteRows =
                            new CompactedRowEncoder(
                                    Arrays.stream(fieldTypes)
                                            .map(type -> type.copy(true))
                                            .toArray(DataType[]::new));
                }
                encoder = deleteRows;
            }
            encoder.startNewRow();
            for (int i = 0; i < getters.length; i++) {
                encoder.encodeField(
                        i,
                        keyOnlyDelete && row.isNullAt(i) ? null : getters[i].getFieldOrNull(row));
            }
            return encoder.finishRow();
        }
    }

    @Override
    public MemoryLogRecords build() throws Exception {
        recordsBuilder.close();
        BytesView bytesView = recordsBuilder.build();
        // Convert BytesView to MemoryLogRecords (may copy if composite)
        return MemoryLogRecords.pointToByteBuffer(bytesView.getByteBuf().nioBuffer());
    }

    @Override
    public void setWriterState(long writerId, int batchSequence) {
        recordsBuilder.setWriterState(writerId, batchSequence);
    }

    @Override
    public void deallocate() {
        memorySegmentPool.returnAll(outputView.allocatedPooledSegments());
    }
}
