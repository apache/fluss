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
import org.apache.fluss.record.MemoryLogRecordsArrowBuilder;
import org.apache.fluss.record.bytesview.MultiBytesView;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.arrow.ArrowWriter;

import java.io.IOException;

import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;

/** A {@link WalBuilder} implementation that builds WAL logs in Arrow format. */
public class ArrowWalBuilder implements WalBuilder {

    private final MemorySegmentPool memorySegmentPool;
    private final ManagedPagedOutputView outputView;
    private final MemoryLogRecordsArrowBuilder recordsBuilder;

    /** Creates a WAL builder with optional append-only encoding (without a change-type vector). */
    public ArrowWalBuilder(
            int schemaId,
            ArrowWriter writer,
            MemorySegmentPool memorySegmentPool,
            boolean appendOnly)
            throws IOException {
        this(schemaId, writer, memorySegmentPool, appendOnly, CURRENT_LOG_MAGIC_VALUE);
    }

    /** Creates a WAL batch with an explicit format version. */
    public ArrowWalBuilder(
            int schemaId,
            ArrowWriter writer,
            MemorySegmentPool memorySegmentPool,
            boolean appendOnly,
            byte magic)
            throws IOException {
        this.memorySegmentPool = memorySegmentPool;
        this.outputView = new ManagedPagedOutputView(memorySegmentPool);
        this.recordsBuilder =
                MemoryLogRecordsArrowBuilder.builder(
                        schemaId, writer, outputView, appendOnly, null, magic);
    }

    @Override
    public void append(ChangeType changeType, InternalRow row) throws Exception {
        recordsBuilder.append(changeType, row);
    }

    @Override
    public MemoryLogRecords build() throws Exception {
        recordsBuilder.close();
        MultiBytesView bytesView = recordsBuilder.build();
        // netty nioBuffer() will deep copy bytes only when the underlying ByteBuf is composite
        // TODO: this is a heavy operation, avoid copy bytes,
        //  MemoryLogRecords supports cross segments
        return MemoryLogRecords.pointToByteBuffer(bytesView.getByteBuf().nioBuffer());
    }

    @Override
    public void setWriterState(long writerId, int batchSequence) {
        recordsBuilder.setWriterState(writerId, batchSequence);
    }

    @Override
    public void setSystemState(int systemRecordCount, byte[] systemStateBytes) {
        recordsBuilder.setSystemState(systemRecordCount, systemStateBytes);
    }

    @Override
    public void deallocate() {
        recordsBuilder.recycleArrowWriter();
        memorySegmentPool.returnAll(outputView.allocatedPooledSegments());
    }
}
