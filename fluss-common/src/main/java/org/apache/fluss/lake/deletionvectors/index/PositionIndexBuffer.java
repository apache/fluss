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

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.lake.deletionvectors.FilePos;
import org.apache.fluss.lake.deletionvectors.index.PositionIndexStore.StagedBucketWriter;
import org.apache.fluss.lake.writer.DuplicatePrimaryKeyException;
import org.apache.fluss.lake.writer.WriterInitContext;
import org.apache.fluss.lake.writer.WriterMemoryPool;
import org.apache.fluss.shaded.guava32.com.google.common.primitives.UnsignedBytes;
import org.apache.fluss.utils.FileUtils;
import org.apache.fluss.utils.IOUtils;

import javax.annotation.Nullable;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicInteger;

/** External sort of one bucket's index entries. Data rows never enter this buffer. */
@Internal
public final class PositionIndexBuffer implements WriterMemoryPool.MemoryOwner, Closeable {
    private static final long DEFAULT_BUFFER_BYTES = 128L << 20;
    private static final int MERGE_FAN_IN = 32;
    // Entry, array header, alignment, list references and sort scratch space.
    private static final int ENTRY_OVERHEAD = 80;
    private static final Comparator<Entry> ORDER =
            Comparator.comparing((Entry e) -> e.key, UnsignedBytes.lexicographicalComparator())
                    .thenComparingLong(e -> e.offset);

    private final WriterMemoryPool pool;
    private final File tmpDir;
    // Share only the ID allocator so a failed rewrite can discard its files and positions together.
    private final AtomicInteger nextFileId;
    private final Map<Integer, String> fileNames = new HashMap<>();
    private int currentFileId;
    private List<Entry> entries = new ArrayList<>();
    private Path spillDir;
    // Active runs occupy [firstRunId, nextRunId), so we need not keep every path in memory.
    private long firstRunId;
    private long nextRunId;
    private long reserved;
    private long reservedForOtherBuffers;

    /** Creates a spillable position index for a single bucket. */
    public PositionIndexBuffer(WriterMemoryPool pool, File tmpDir) {
        this(pool, tmpDir, new AtomicInteger());
    }

    private PositionIndexBuffer(WriterMemoryPool pool, File tmpDir, AtomicInteger nextFileId) {
        this.pool = pool;
        this.tmpDir = tmpDir;
        this.nextFileId = nextFileId;
        pool.register(this);
    }

    /** Returns the local spill directory for a writer. */
    public static File tempDirectory(WriterInitContext context) {
        String[] dirs = context.ioTmpDirs();
        return new File(
                dirs == null || dirs.length == 0 ? System.getProperty("java.io.tmpdir") : dirs[0]);
    }

    /** Returns the shared memory pool or a bounded pool for a standalone writer. */
    public static WriterMemoryPool memoryPool(WriterInitContext context) {
        WriterMemoryPool pool = context.writerMemoryPool();
        return pool == null ? new WriterMemoryPool(DEFAULT_BUFFER_BYTES) : pool;
    }

    /** Reserves part of this buffer's budget for a second writer sharing the same file IDs. */
    public PositionIndexBuffer split(long bytes) throws IOException {
        pool.reserve(this, bytes);
        reservedForOtherBuffers += bytes;
        return new PositionIndexBuffer(new WriterMemoryPool(bytes), tmpDir, nextFileId);
    }

    /** Allocates the local file ID used by this bucket's staged positions. */
    public int addFile(String name) {
        int id = nextFileId.getAndIncrement();
        fileNames.put(id, name);
        return id;
    }

    /** Records the next row's position before the write can roll over to a new file. */
    public void addRow(byte[] key, long offset, RowPositionProvider writer) throws IOException {
        long position = writer.currentRows();
        if (position == 0) {
            currentFileId = addFile(new FsPath(writer.currentPath().toString()).getName());
        }
        add(key, offset, currentFileId, position);
    }

    /** Adds a row position or a tombstone to the sort. */
    public void add(byte[] key, long offset, int fileId, long position) throws IOException {
        long bytes = ENTRY_OVERHEAD + (long) key.length;
        pool.reserve(this, bytes);
        reserved += bytes;
        entries.add(new Entry(key, offset, fileId, position));
        // The pool permits one oversized entry when no other owner can spill.
        if (bytes > pool.capacity() - reservedForOtherBuffers) {
            spill();
        }
    }

    @Override
    public long spillableBytes() {
        return reserved;
    }

    @Override
    public void spill() throws IOException {
        if (entries.isEmpty()) {
            return;
        }
        ensureSpillDir();
        writeRun(sortedInMemoryEntries());
        release();
    }

    private void ensureSpillDir() throws IOException {
        if (spillDir == null) {
            Files.createDirectories(tmpDir.toPath());
            spillDir = Files.createTempDirectory(tmpDir.toPath(), "fluss-position-index-");
        }
    }

    /** Emits the sorted entries and their file names. */
    public void writeTo(StagedBucketWriter writer) throws IOException {
        fileNames.forEach(writer::addFile);
        if (nextRunId == 0) {
            writeIndex(sortedInMemoryEntries(), writer);
            return;
        }

        spill();
        mergeRunsIfNeeded();
        try (MergedRunReader reader = new MergedRunReader(firstRunId, nextRunId)) {
            writeIndex(reader, writer);
        }
    }

    /** Takes the other buffer's entries and sorted runs for a single duplicate key check. */
    public void mergeFrom(PositionIndexBuffer other) throws IOException {
        fileNames.putAll(other.fileNames);
        entries.addAll(other.entries);
        other.entries.clear();
        if (other.nextRunId > 0) {
            ensureSpillDir();
            for (long id = other.firstRunId; id < other.nextRunId; id++) {
                Files.move(other.runPath(id), runPath(nextRunId++));
            }
        }
    }

    /** Merge the oldest runs until the final merge can open all remaining inputs at once. */
    private void mergeRunsIfNeeded() throws IOException {
        while (nextRunId - firstRunId > MERGE_FAN_IN) {
            long endRunId = firstRunId + MERGE_FAN_IN;
            try (MergedRunReader reader = new MergedRunReader(firstRunId, endRunId)) {
                writeRun(reader);
            }
            while (firstRunId < endRunId) {
                Files.delete(runPath(firstRunId));
                firstRunId++;
            }
        }
    }

    private EntryReader sortedInMemoryEntries() {
        entries.sort(ORDER);
        Iterator<Entry> iterator = entries.iterator();
        return () -> iterator.hasNext() ? iterator.next() : null;
    }

    /** A live row is already in a data file, so only deletes may precede a key's last entry. */
    private static void writeIndex(EntryReader reader, StagedBucketWriter writer)
            throws IOException {
        Entry current = reader.next();
        while (current != null) {
            Entry next = reader.next();
            if (next != null && Arrays.equals(current.key, next.key)) {
                if (!current.isDelete()) {
                    throw new DuplicatePrimaryKeyException(
                            "Duplicate live key at offsets "
                                    + current.offset
                                    + " and "
                                    + next.offset);
                }
            } else if (current.isDelete()) {
                writer.delete(current.key);
            } else {
                writer.put(current.key, current.filePos());
            }
            current = next;
        }
    }

    private Path runPath(long id) {
        return spillDir.resolve("run-" + id);
    }

    private void writeRun(EntryReader reader) throws IOException {
        Path path = runPath(nextRunId);
        try (DataOutputStream out =
                new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(path)))) {
            for (Entry entry = reader.next(); entry != null; entry = reader.next()) {
                out.writeInt(entry.key.length);
                out.write(entry.key);
                out.writeLong(entry.offset);
                out.writeInt(entry.fileId);
                out.writeLong(entry.position);
            }
            // An unexpected EOF must fail the write, even on an entry boundary.
            out.writeInt(-1);
        }
        nextRunId++;
    }

    private void release() {
        entries = new ArrayList<>();
        pool.release(reserved);
        reserved = 0;
    }

    @Override
    public void close() {
        release();
        pool.release(reservedForOtherBuffers);
        reservedForOtherBuffers = 0;
        pool.unregister(this);
        if (spillDir != null) {
            FileUtils.deleteDirectoryQuietly(spillDir.toFile());
            spillDir = null;
        }
    }

    /** Supplies the file and position of the next row to be written. */
    public interface RowPositionProvider {

        /** Returns the path of the file that will receive the next row. */
        CharSequence currentPath();

        /** Returns the number of rows already written to the current file. */
        long currentRows();
    }

    @FunctionalInterface
    private interface EntryReader {
        /** Returns the next entry in key and offset order, or null at the end. */
        @Nullable
        Entry next() throws IOException;
    }

    private static final class Entry {
        final byte[] key;
        final long offset;
        final int fileId;
        final long position;

        Entry(byte[] key, long offset, int fileId, long position) {
            this.key = key;
            this.offset = offset;
            this.fileId = fileId;
            this.position = position;
        }

        boolean isDelete() {
            return fileId < 0;
        }

        FilePos filePos() {
            return new FilePos(fileId, position);
        }
    }

    private static final class SortedRunReader implements Closeable {
        private final DataInputStream in;
        private Entry head;

        SortedRunReader(Path path) throws IOException {
            in = new DataInputStream(new BufferedInputStream(Files.newInputStream(path)));
        }

        boolean advance() throws IOException {
            int length = in.readInt();
            if (length == -1) {
                return false;
            }
            byte[] key = new byte[length];
            in.readFully(key);
            head = new Entry(key, in.readLong(), in.readInt(), in.readLong());
            return true;
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    /** Merges sorted runs while keeping just the next entry of each run in the queue. */
    private final class MergedRunReader implements EntryReader, Closeable {
        private final List<SortedRunReader> openReaders = new ArrayList<>();
        private final PriorityQueue<SortedRunReader> queue =
                new PriorityQueue<>(Comparator.comparing(reader -> reader.head, ORDER));

        MergedRunReader(long start, long end) throws IOException {
            try {
                for (long id = start; id < end; id++) {
                    SortedRunReader reader = new SortedRunReader(runPath(id));
                    openReaders.add(reader);
                    if (reader.advance()) {
                        queue.add(reader);
                    }
                }
            } catch (Throwable t) {
                close();
                throw t;
            }
        }

        @Override
        @Nullable
        public Entry next() throws IOException {
            SortedRunReader reader = queue.poll();
            if (reader == null) {
                return null;
            }
            Entry entry = reader.head;
            if (reader.advance()) {
                queue.add(reader);
            }
            return entry;
        }

        @Override
        public void close() {
            IOUtils.closeAllQuietly(openReaders);
        }
    }
}
