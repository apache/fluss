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

package org.apache.fluss.lake.writer;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.exception.TableNoLongerTierableException;
import org.apache.fluss.record.LogRecord;

import java.io.Closeable;
import java.io.IOException;
import java.util.PrimitiveIterator;

/**
 * The LakeWriter interface for writing records to a lake. It extends the Closeable interface to
 * ensure resources are released after use.
 *
 * @param <WriteResult> the type of the write result
 * @since 0.7
 */
@PublicEvolving
public interface LakeWriter<WriteResult> extends Closeable {
    /**
     * Writes a record to the lake.
     *
     * @param record the record to write
     * @throws IOException if an I/O error occurs
     */
    void write(LogRecord record) throws IOException;

    /**
     * Records the positions of rows to delete from a data file in the {@link
     * WriterInitContext#baseSnapshotId() base snapshot}.
     *
     * <p>For tables with deletion vectors and a base snapshot, supply all position deletes on the
     * writer thread before the first call to {@link #write} or {@link #complete()}. The same file
     * may be supplied multiple times. The writer consumes the positions before returning.
     *
     * <p>If the file is missing from the base snapshot, this method or {@link #complete()} throws
     * {@link TableNoLongerTierableException}.
     *
     * @param dataFile the name of a data file of the base snapshot
     * @param positions the zero-based positions of the deleted rows
     * @throws IOException if an I/O error occurs
     */
    default void writePositionDeletes(String dataFile, PrimitiveIterator.OfLong positions)
            throws IOException {
        throw new UnsupportedOperationException("Position deletes are not supported.");
    }

    /**
     * Completes the writing process and returns the write result.
     *
     * @return the write result
     * @throws DuplicatePrimaryKeyException if a deletion vector writer receives another change for
     *     a primary key after a live row for that key in the same tiering round
     * @throws IOException if an I/O error occurs
     */
    WriteResult complete() throws IOException;
}
