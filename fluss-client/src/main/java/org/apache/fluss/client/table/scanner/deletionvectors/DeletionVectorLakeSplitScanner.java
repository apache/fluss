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
import org.apache.fluss.utils.CloseableIterator;
import org.apache.fluss.utils.IOUtils;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.NoSuchElementException;

/**
 * Reads the rows of a {@link DeletionVectorLakeSplit} that its deletion vector does not hold. It
 * reads the columns the lake source projects.
 */
@Internal
public final class DeletionVectorLakeSplitScanner implements BatchScanner {

    private final LakeSource<LakeSplit> lakeSource;
    private final DeletionVectorLakeSplit split;

    @Nullable private LiveRowIterator rows;

    public DeletionVectorLakeSplitScanner(
            LakeSource<LakeSplit> lakeSource, DeletionVectorLakeSplit split) {
        this.lakeSource = lakeSource;
        this.split = split;
    }

    @Nullable
    @Override
    public CloseableIterator<InternalRow> pollBatch(Duration timeout) throws IOException {
        if (rows == null) {
            Roaring64Bitmap deletedPositions =
                    DeletionVectorUtils.deserialize(
                            split.getTableBucket(),
                            "deletion vector of " + split.getLakeSplit().fileNames(),
                            split.getDeletionVector());
            RecordReader reader = lakeSource.createRecordReader(split::getLakeSplit);
            if (!(reader instanceof SupportsRowPositions)) {
                throw new UnsupportedOperationException(
                        "The lake reader does not support row positions, which tables with"
                                + " deletion vectors require: "
                                + reader.getClass().getName());
            }
            rows =
                    new LiveRowIterator(
                            ((SupportsRowPositions) reader).readWithPos(), deletedPositions);
        }
        return rows.hasNext() ? rows : null;
    }

    @Override
    public void close() throws IOException {
        IOUtils.closeQuietly(rows);
    }

    private static final class LiveRowIterator implements CloseableIterator<InternalRow> {

        private final CloseableIterator<RowWithPosResult> rowsWithPos;
        private final Roaring64Bitmap deletedPositions;
        @Nullable private InternalRow nextRow;

        private LiveRowIterator(
                CloseableIterator<RowWithPosResult> rowsWithPos, Roaring64Bitmap deletedPositions) {
            this.rowsWithPos = rowsWithPos;
            this.deletedPositions = deletedPositions;
        }

        @Override
        public boolean hasNext() {
            while (nextRow == null && rowsWithPos.hasNext()) {
                RowWithPosResult rowWithPos = rowsWithPos.next();
                if (!deletedPositions.contains(rowWithPos.getPos())) {
                    nextRow = rowWithPos.getRow();
                }
            }
            return nextRow != null;
        }

        @Override
        public InternalRow next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            InternalRow row = nextRow;
            nextRow = null;
            return row;
        }

        @Override
        public void close() {
            rowsWithPos.close();
        }
    }
}
