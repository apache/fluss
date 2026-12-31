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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.client.table.scanner.batch.BatchScanner;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.RecordReader;
import org.apache.fluss.lake.source.RowWithPosResult;
import org.apache.fluss.lake.source.SupportsRowPositions;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.utils.AbstractIterator;
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;

import org.roaringbitmap.longlong.Roaring64NavigableMap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Reads the rows of a {@link DeletionVectorAwareLakeSplit} that its deletion vectors do not hold.
 * It reads the columns the lake source projects.
 */
@Internal
public final class DeletionVectorAwareLakeSplitScanner implements BatchScanner {

    // shared by all data files without deletes, so it must not be modified
    private static final Roaring64NavigableMap EMPTY_BITMAP = new Roaring64NavigableMap();

    private final LakeSource<LakeSplit> lakeSource;
    private final DeletionVectorAwareLakeSplit split;

    @Nullable private RecordReader recordReader;
    @Nullable private LiveRowIterator rows;

    public DeletionVectorAwareLakeSplitScanner(
            LakeSource<LakeSplit> lakeSource, DeletionVectorAwareLakeSplit split) {
        this.lakeSource = lakeSource;
        this.split = split;
    }

    @Nullable
    @Override
    public CloseableIterator<InternalRow> pollBatch(Duration timeout) throws IOException {
        if (rows == null) {
            Map<String, Roaring64NavigableMap> deletedPositions = new HashMap<>();
            for (String fileName : split.getLakeSplit().fileNames()) {
                byte[] deletionVector = split.getDeletionVectors().get(fileName);
                deletedPositions.put(
                        fileName,
                        deletionVector == null
                                ? EMPTY_BITMAP
                                : DeletionVectorUtils.deserialize(
                                        split.getTableBucket(), fileName, deletionVector));
            }
            recordReader = lakeSource.createRecordReader(split::getLakeSplit);
            if (!(recordReader instanceof SupportsRowPositions)) {
                throw new UnsupportedOperationException(
                        "The lake reader does not support row positions, which tables with"
                                + " deletion vectors require: "
                                + recordReader.getClass().getName());
            }
            rows =
                    new LiveRowIterator(
                            ((SupportsRowPositions) recordReader).readWithPos(), deletedPositions);
        }
        return rows.hasNext() ? rows : null;
    }

    @Override
    public void close() throws IOException {
        try {
            IOUtils.closeAll(rows, recordReader);
        } catch (Exception e) {
            throw new IOException("Failed to close the lake reader", e);
        }
    }

    private static final class LiveRowIterator extends AbstractIterator<InternalRow>
            implements CloseableIterator<InternalRow> {

        private final CloseableIterator<RowWithPosResult> rowsWithPos;
        // by data file name, with EMPTY_BITMAP for a file without deletes
        private final Map<String, Roaring64NavigableMap> deletedPositions;

        private LiveRowIterator(
                CloseableIterator<RowWithPosResult> rowsWithPos,
                Map<String, Roaring64NavigableMap> deletedPositions) {
            this.rowsWithPos = rowsWithPos;
            this.deletedPositions = deletedPositions;
        }

        @Override
        protected InternalRow makeNext() {
            while (rowsWithPos.hasNext()) {
                RowWithPosResult rowWithPos = rowsWithPos.next();
                Roaring64NavigableMap deletedPositionsOfFile =
                        deletedPositions.get(rowWithPos.getFileName());
                if (deletedPositionsOfFile == null) {
                    throw new IllegalStateException(
                            String.format(
                                    "The lake reader returned a row of data file %s, which the"
                                            + " split does not read.",
                                    rowWithPos.getFileName()));
                }
                if (deletedPositionsOfFile == EMPTY_BITMAP
                        || !deletedPositionsOfFile.contains(rowWithPos.getPos())) {
                    return rowWithPos.getRow();
                }
            }
            return allDone();
        }

        @Override
        public void close() {
            rowsWithPos.close();
        }
    }
}
