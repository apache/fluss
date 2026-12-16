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

package org.apache.fluss.kafka.transcode;

import org.apache.fluss.memory.LazyMemorySegmentPool;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.MemorySegmentPool;

import org.apache.kafka.common.errors.RecordTooLargeException;

import javax.annotation.concurrent.NotThreadSafe;

import java.util.List;
import java.util.concurrent.RejectedExecutionException;

/** A non-blocking view of the shared server pool for one physical write target. */
@NotThreadSafe
final class BoundedMemorySegmentPool implements MemorySegmentPool {
    private final LazyMemorySegmentPool delegate;
    private final long maxPages;
    private int borrowedPages;

    BoundedMemorySegmentPool(LazyMemorySegmentPool delegate, long remainingBytes) {
        this.delegate = delegate;
        // The converter checks the exact encoded size, so the last page may be partially used.
        this.maxPages = remainingBytes <= 0 ? 0 : (remainingBytes - 1) / delegate.pageSize() + 1;
    }

    /** Returns the shared pool's page size. */
    @Override
    public int pageSize() {
        return delegate.pageSize();
    }

    /** Returns the capacity available to this target when the shared pool is idle. */
    @Override
    public long totalSize() {
        return Math.min(delegate.totalSize() / pageSize(), maxPages) * pageSize();
    }

    /** Borrows the next page without waiting on the request processor. */
    @Override
    public MemorySegment nextSegment() {
        return allocatePages(1).get(0);
    }

    /** Rejects oversized output before checking for transient pressure on the shared pool. */
    @Override
    public List<MemorySegment> allocatePages(int required) {
        if (required > maxPages - borrowedPages) {
            throw new RecordTooLargeException(
                    "Partitioned Kafka output exceeds the configured byte limit.");
        }
        List<MemorySegment> pages =
                delegate.tryAllocatePages(required)
                        .orElseThrow(
                                () ->
                                        new RejectedExecutionException(
                                                "No server buffer pages available for partitioned Kafka output."));
        borrowedPages += required;
        return pages;
    }

    /** Releases one output page to the shared pool. */
    @Override
    public void returnPage(MemorySegment segment) {
        delegate.returnPage(segment);
        borrowedPages--;
    }

    /** Releases the WAL builder's pages after encoding or on failure. */
    @Override
    public void returnAll(List<MemorySegment> memory) {
        delegate.returnAll(memory);
        borrowedPages -= memory.size();
    }

    /** Returns the free pages that fit within this target's remaining budget. */
    @Override
    public int freePages() {
        return (int) Math.min(delegate.freePages(), maxPages - borrowedPages);
    }

    /** Returns the bytes currently available in whole pages. */
    @Override
    public long availableMemory() {
        return (long) freePages() * pageSize();
    }

    /** The WAL builder owns borrowed pages and the server owns the shared pool. */
    @Override
    public void close() {}
}
