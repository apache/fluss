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

package org.apache.fluss.record.bytesview;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.record.send.WritableOutput;
import org.apache.fluss.shaded.netty4.io.netty.buffer.ByteBuf;
import org.apache.fluss.shaded.netty4.io.netty.buffer.Unpooled;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.GatheringByteChannel;
import java.util.ArrayList;
import java.util.List;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/** A {@link BytesView} that is consisted of multiple {@link BytesView}s. */
public class MultiBytesView implements BytesView {

    private final BytesView[] views;
    private final int bytesLength;
    private final int zeroCopyLength;

    private MultiBytesView(BytesView[] views) {
        this.views = views;
        int bytesLength = 0;
        int zeroCopyLength = 0;
        for (BytesView view : views) {
            bytesLength += view.getBytesLength();
            zeroCopyLength += view.getZeroCopyLength();
        }
        this.bytesLength = bytesLength;
        this.zeroCopyLength = zeroCopyLength;
    }

    @Override
    public ByteBuf getByteBuf() {
        ByteBuf[] bufs = new ByteBuf[views.length];
        for (int i = 0; i < views.length; i++) {
            bufs[i] = views[i].getByteBuf();
        }
        return Unpooled.wrappedBuffer(bufs.length, bufs);
    }

    @Override
    public int getBytesLength() {
        return bytesLength;
    }

    @Override
    public int getZeroCopyLength() {
        return zeroCopyLength;
    }

    /**
     * Writes all memory segments to a blocking gathering channel. Each call uses fresh buffers, so
     * repeated writes leave the view unchanged.
     *
     * @return the number of bytes written
     * @throws UnsupportedOperationException if any child is not a {@link MemorySegmentBytesView}
     * @throws IOException if the write fails or makes no progress
     */
    @Internal
    public int writeFullyTo(GatheringByteChannel channel) throws IOException {
        ByteBuffer[] buffers = new ByteBuffer[views.length];
        long total = 0L;
        for (int i = 0; i < views.length; i++) {
            if (!(views[i] instanceof MemorySegmentBytesView)) {
                throw new UnsupportedOperationException(
                        "writeFullyTo only supports MemorySegmentBytesView segments.");
            }
            buffers[i] = ((MemorySegmentBytesView) views[i]).getByteBuffer();
            total += buffers[i].remaining();
        }
        checkArgument(
                total == bytesLength,
                "Invalid aggregate bytes length: expected %s, actual %s",
                bytesLength,
                total);
        long written = 0L;
        while (written < total) {
            long count = channel.write(buffers);
            if (count == 0) {
                throw new IOException("Gathering write made no progress.");
            }
            written += count;
        }
        return (int) written;
    }

    /** Serialize all the bytes into the given {@link WritableOutput}. */
    public void writeTo(WritableOutput output) {
        for (BytesView view : views) {
            output.writeBytes(view);
        }
    }

    // ------------------------------------------------------------------------------------------

    /** Create a new {@link Builder} to build a {@link MultiBytesView}. */
    public static Builder builder() {
        return new Builder();
    }

    /** A builder to build a {@link MultiBytesView}. */
    public static class Builder {

        private final List<BytesView> views = new ArrayList<>();
        private FileRegionBytesView lastFileRegionView = null;

        /**
         * Adds a bytes section from a byte array.
         *
         * @param bytes the byte array to add as a bytes view
         * @return this builder instance for method chaining
         */
        public Builder addBytes(byte[] bytes) {
            views.add(new ByteBufBytesView(bytes));
            lastFileRegionView = null;
            return this;
        }

        /**
         * Adds a bytes section from a range of {@link MemorySegment}.
         *
         * @param memorySegment the memory segment to read bytes from
         * @param position the starting position in the memory segment
         * @param size the number of bytes to read from the memory segment
         * @return this builder instance for method chaining
         */
        public Builder addBytes(MemorySegment memorySegment, int position, int size) {
            views.add(new MemorySegmentBytesView(memorySegment, position, size));
            lastFileRegionView = null;
            return this;
        }

        public Builder addMemorySegmentByteViewList(List<MemorySegmentBytesView> bytesViewList) {
            views.addAll(bytesViewList);
            lastFileRegionView = null;
            return this;
        }

        /**
         * Adds a bytes section from a range of {@link FileChannel}. If this file region is
         * continuous with the last added file region view from the same channel, they will be
         * merged to improve file read performance.
         *
         * @param fileChannel the file channel to read bytes from
         * @param position the starting position in the file channel
         * @param size the number of bytes to read from the file channel
         * @return this builder instance for method chaining
         */
        public Builder addBytes(FileChannel fileChannel, long position, int size) {
            if (lastFileRegionView != null
                    && lastFileRegionView.fileChannel == fileChannel
                    && lastFileRegionView.position + lastFileRegionView.size == position) {
                // merge file region with previous one if they are continuous to improve
                // file read performance.
                lastFileRegionView =
                        new FileRegionBytesView(
                                lastFileRegionView.fileChannel,
                                lastFileRegionView.position,
                                lastFileRegionView.size + size);
                views.set(views.size() - 1, lastFileRegionView);
            } else {
                lastFileRegionView = new FileRegionBytesView(fileChannel, position, size);
                views.add(lastFileRegionView);
            }
            return this;
        }

        public boolean isEmpty() {
            return views.isEmpty();
        }

        /**
         * Adds a {@link BytesView} directly. If the view is a {@link MultiBytesView}, its inner
         * views are added individually. {@link FileRegionBytesView} instances are handled through
         * {@link #addBytes(FileChannel, long, int)} to preserve file region merging.
         *
         * @param bytesView the bytes view to add
         * @return this builder instance for method chaining
         */
        public Builder addBytes(BytesView bytesView) {
            if (bytesView instanceof MultiBytesView) {
                MultiBytesView multi = (MultiBytesView) bytesView;
                for (BytesView inner : multi.views) {
                    addBytes(inner);
                }
            } else if (bytesView instanceof FileRegionBytesView) {
                FileRegionBytesView fileView = (FileRegionBytesView) bytesView;
                addBytes(fileView.fileChannel, fileView.position, fileView.size);
            } else {
                views.add(bytesView);
                lastFileRegionView = null;
            }
            return this;
        }

        /** Builds a {@link MultiBytesView}. */
        public MultiBytesView build() {
            return new MultiBytesView(views.toArray(new BytesView[0]));
        }
    }

    public BytesView[] getBytesViews() {
        return views;
    }

    @VisibleForTesting
    public BytesView getBytesView(int index) {
        return views[index];
    }
}
