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

package org.apache.fluss.flink.tiering;

import org.apache.fluss.flink.tiering.committer.TestingCommittable;
import org.apache.fluss.flink.tiering.source.TestingWriteResultSerializer;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.CommitterInitContext;
import org.apache.fluss.lake.committer.LakeCommitResult;
import org.apache.fluss.lake.committer.PartitionMarkDoneCommitter;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.lake.writer.LakeWriter;
import org.apache.fluss.lake.writer.TieringTableValidator;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.LogRecord;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;

/** An implementation of {@link LakeTieringFactory} for testing purpose. */
public class TestingLakeTieringFactory
        implements LakeTieringFactory<TestingWriteResult, TestingCommittable>,
                TieringTableValidator {

    @Nullable private TestingLakeCommitter testingLakeCommitter;

    // the exception to be thrown when complete() is called on created lake writers
    @Nullable private final IOException writerCompleteException;

    private final List<TestingLakeWriter> createdLakeWriters = new ArrayList<>();

    // the failures of write() and writePositionDeletes() of lake writers created from then on
    @Nullable private IOException writeFailure;
    @Nullable private RuntimeException positionDeletesFailure;

    public TestingLakeTieringFactory(@Nullable TestingLakeCommitter testingLakeCommitter) {
        this(testingLakeCommitter, null);
    }

    public TestingLakeTieringFactory(
            @Nullable TestingLakeCommitter testingLakeCommitter,
            @Nullable IOException writerCompleteException) {
        this.testingLakeCommitter = testingLakeCommitter;
        this.writerCompleteException = writerCompleteException;
    }

    public TestingLakeTieringFactory() {
        this(null);
    }

    /** Makes every write of the lake writers created from now on fail with {@code failure}. */
    public void setWriteFailure(@Nullable IOException failure) {
        this.writeFailure = failure;
    }

    /** Makes the position deletes of the lake writers created from now on fail with it. */
    public void setPositionDeletesFailure(@Nullable RuntimeException failure) {
        this.positionDeletesFailure = failure;
    }

    @Override
    public void validateTable(TableInfo tableInfo) throws IOException {}

    @Override
    public LakeWriter<TestingWriteResult> createLakeWriter(WriterInitContext writerInitContext)
            throws IOException {
        TestingLakeWriter lakeWriter =
                new TestingLakeWriter(writerInitContext, writerCompleteException);
        lakeWriter.writeFailure = writeFailure;
        lakeWriter.positionDeletesFailure = positionDeletesFailure;
        createdLakeWriters.add(lakeWriter);
        return lakeWriter;
    }

    public List<TestingLakeWriter> getCreatedLakeWriters() {
        return createdLakeWriters;
    }

    @Override
    public SimpleVersionedSerializer<TestingWriteResult> getWriteResultSerializer() {
        return new TestingWriteResultSerializer();
    }

    @Override
    public PartitionMarkDoneCommitter<TestingWriteResult, TestingCommittable> createLakeCommitter(
            CommitterInitContext committerInitContext) throws IOException {
        if (testingLakeCommitter == null) {
            this.testingLakeCommitter = new TestingLakeCommitter();
        }
        return testingLakeCommitter;
    }

    @Override
    public boolean supportsPartitionMarkDone() {
        return true;
    }

    @Override
    public SimpleVersionedSerializer<TestingCommittable> getCommittableSerializer() {
        throw new UnsupportedOperationException(
                "method getCommittableSerializer is not supported.");
    }

    /**
     * A lake writer for testing that tracks its context, what was written to it and whether it is
     * closed.
     */
    public static final class TestingLakeWriter implements LakeWriter<TestingWriteResult> {

        private final WriterInitContext initContext;

        @Nullable private final IOException completeException;

        @Nullable private IOException writeFailure;

        @Nullable private RuntimeException positionDeletesFailure;

        // the offset and change type of each written record, like "3+U"
        private final List<String> writtenRecords = new ArrayList<>();

        private final Map<String, List<Long>> positionDeletes = new LinkedHashMap<>();

        private boolean completed;

        private boolean closed;

        public TestingLakeWriter(
                WriterInitContext initContext, @Nullable IOException completeException) {
            this.initContext = initContext;
            this.completeException = completeException;
        }

        @Override
        public void write(LogRecord record) throws IOException {
            if (writeFailure != null) {
                throw writeFailure;
            }
            writtenRecords.add(record.logOffset() + record.getChangeType().shortString());
        }

        @Override
        public void writePositionDeletes(String dataFile, PrimitiveIterator.OfLong positions) {
            if (positionDeletesFailure != null) {
                throw positionDeletesFailure;
            }
            List<Long> deleted = positionDeletes.computeIfAbsent(dataFile, f -> new ArrayList<>());
            positions.forEachRemaining((long position) -> deleted.add(position));
        }

        @Override
        public TestingWriteResult complete() throws IOException {
            if (completeException != null) {
                throw completeException;
            }
            completed = true;
            return new TestingWriteResult(writtenRecords.size());
        }

        @Override
        public void close() throws IOException {
            closed = true;
        }

        public WriterInitContext getInitContext() {
            return initContext;
        }

        public List<String> getWrittenRecords() {
            return writtenRecords;
        }

        public Map<String, List<Long>> getPositionDeletes() {
            return positionDeletes;
        }

        public boolean isCompleted() {
            return completed;
        }

        public boolean isClosed() {
            return closed;
        }
    }

    /** A lake committer for testing purpose. */
    public static final class TestingLakeCommitter
            implements PartitionMarkDoneCommitter<TestingWriteResult, TestingCommittable> {

        private long currentSnapshot;

        @Nullable private final CommittedLakeSnapshot mockMissingCommittedLakeSnapshot;

        private int markDonePreparations;

        private boolean partitionMarkDoneEnabled;

        @Nullable private LakeCommitResult commitResult;

        @Nullable private IOException commitFailure;

        private final List<TestingCommittable> abortedCommittables = new ArrayList<>();

        public TestingLakeCommitter() {
            this(null);
        }

        public TestingLakeCommitter(CommittedLakeSnapshot mockMissingCommittedLakeSnapshot) {
            this.mockMissingCommittedLakeSnapshot = mockMissingCommittedLakeSnapshot;
        }

        public void enablePartitionMarkDone() {
            this.partitionMarkDoneEnabled = true;
        }

        @Override
        public boolean preparePartitionMarkDone(TestingCommittable committable) {
            markDonePreparations++;
            return partitionMarkDoneEnabled && commitResult != null;
        }

        @Override
        public TestingCommittable toCommittable(List<TestingWriteResult> testingWriteResults)
                throws IOException {
            List<Integer> writeResults = new ArrayList<>();
            for (TestingWriteResult testingWriteResult : testingWriteResults) {
                writeResults.add(testingWriteResult.getWriteResult());
            }
            return new TestingCommittable(writeResults);
        }

        @Override
        public LakeCommitResult commit(TestingCommittable committable, CommitContext context)
                throws IOException {
            if (commitFailure != null) {
                throw commitFailure;
            }
            return commitResult != null
                    ? commitResult
                    : LakeCommitResult.committedIsReadable(++currentSnapshot);
        }

        @Override
        public void abort(TestingCommittable committable) throws IOException {
            abortedCommittables.add(committable);
        }

        @Override
        public @Nullable CommittedLakeSnapshot getMissingLakeSnapshot(
                @Nullable Long knownSnapshotId) throws IOException {
            if (mockMissingCommittedLakeSnapshot != null && knownSnapshotId == null) {
                return mockMissingCommittedLakeSnapshot;
            }
            return null;
        }

        /** Overrides the commit result, or restores the default when null. */
        public void setCommitResult(@Nullable LakeCommitResult commitResult) {
            this.commitResult = commitResult;
        }

        /** Makes every commit fail with the given exception, or succeed again when null. */
        public void setCommitFailure(@Nullable IOException commitFailure) {
            this.commitFailure = commitFailure;
        }

        public int getMarkDonePreparations() {
            return markDonePreparations;
        }

        public List<TestingCommittable> getAbortedCommittables() {
            return abortedCommittables;
        }

        @Override
        public void close() throws Exception {}
    }
}
