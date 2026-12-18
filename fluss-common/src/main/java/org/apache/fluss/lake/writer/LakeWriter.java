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
     * Writes the positions of deleted rows of a data file of the base snapshot ({@link
     * WriterInitContext#baseSnapshotId()}); {@link #complete()} returns the resulting delete files.
     *
     * <p>Called only for tables with deletion vectors that have a base snapshot, on the thread that
     * calls {@link #write}, before {@link #complete()}. A data file may come several times. The
     * writer consumes the positions before it returns. A data file the base snapshot does not have
     * fails with {@link TableNoLongerTierableException}, here or in {@link #complete()}.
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
