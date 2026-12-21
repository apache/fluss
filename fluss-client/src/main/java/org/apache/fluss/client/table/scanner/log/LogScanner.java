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

package org.apache.fluss.client.table.scanner.log;

import org.apache.fluss.annotation.PublicEvolving;
import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.metadata.TableBucket;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Set;

/**
 * Reads log data from a single Fluss table.
 *
 * <p>{@link #consume()} binds to the current table ID. If the table is dropped or recreated,
 * polling throws {@link org.apache.fluss.exception.InvalidTableException}. Open a new scanner to
 * read the replacement table.
 *
 * <p>Use {@code subscribe(...)} to select buckets manually or {@code consume(...)} to let the
 * consumer group assign them. Mixing active modes throws {@link IllegalStateException}. To switch
 * to managed consumption, unsubscribe all manual buckets first. To switch to manual subscriptions,
 * call {@link #stopConsume()} first, even if the group has assigned no buckets yet.
 *
 * <p>Managed consumption requires {@code client.consumer.group.id} on the connection and starts at
 * the committed offset or follows the configured reset policy. Poll regularly to receive assignment
 * changes and maintain membership.
 *
 * <p>With automatic commits enabled, polling periodically submits consumed offsets asynchronously.
 * Managed scanners also commit the positions of buckets they release during a rebalance or when you
 * call {@link #stopConsume()} or {@link #close()}. Manual scanners check the periodic interval once
 * more on close. See {@link OffsetCommitCallback} for callback delivery.
 *
 * @since 0.1
 */
@PublicEvolving
public interface LogScanner extends AutoCloseable {

    /** Starts managed consumption of this table without a rebalance listener. */
    default void consume() {
        consume(null);
    }

    /**
     * Joins the consumer group for this table with an optional rebalance listener. Call {@link
     * #poll(Duration)} to receive assignments.
     *
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if the configured group ID
     *     is missing or invalid
     * @throws IllegalStateException if any manual subscriptions remain or the call is made from a
     *     rebalance callback
     */
    default void consume(@Nullable ConsumerRebalanceListener listener) {
        throw new UnsupportedOperationException();
    }

    /**
     * Releases assigned buckets and leaves the consumer group, if joined. The scanner can then
     * accept manual subscriptions or resume managed consumption.
     *
     * @throws IllegalStateException if any manual subscriptions remain or the call is made from a
     *     rebalance callback
     */
    default void stopConsume() {
        throw new UnsupportedOperationException();
    }

    /** Returns an immutable snapshot of the currently assigned or manually subscribed buckets. */
    default Set<TableBucket> assignment() {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the next fetch offset. Throws {@link IllegalStateException} if the bucket is
     * unassigned.
     */
    default long position(TableBucket bucket) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the group's committed offsets, omitting buckets with no commit, using the request
     * timeout.
     */
    default Map<TableBucket, OffsetMetadata> committed(Set<TableBucket> buckets) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the group's committed offsets, omitting uncommitted buckets. Throws {@link
     * org.apache.fluss.exception.TimeoutException} on timeout.
     */
    default Map<TableBucket, OffsetMetadata> committed(Set<TableBucket> buckets, Duration timeout) {
        throw new UnsupportedOperationException();
    }

    /** Sets the next fetch position of an assigned bucket to a non-negative offset. */
    default void seek(TableBucket bucket, long offset) {
        throw new UnsupportedOperationException();
    }

    /**
     * Seeks to the earliest available offsets. An empty collection selects all assigned buckets.
     */
    default void seekToBeginning(Collection<TableBucket> buckets) {
        throw new UnsupportedOperationException();
    }

    /** Seeks to the log end. An empty collection selects all assigned buckets. */
    default void seekToEnd(Collection<TableBucket> buckets) {
        throw new UnsupportedOperationException();
    }

    /**
     * The earliest offset to fetch from. Fluss uses "-2" to indicate fetching from log start
     * offset.
     */
    long EARLIEST_OFFSET = -2L;

    /** The latest offset to fetch from. */
    long LATEST_OFFSET = -1L;

    /**
     * The latest offset to fetch to. Fluss uses this to indicate the default stopping offset for
     * unbounded Fluss sources.
     */
    long NO_STOPPING_OFFSET = Long.MIN_VALUE;

    /**
     * Poll log data from tablet server.
     *
     * <p>On each poll, scanner will try to use the last scanned offset as the starting offset and
     * fetch sequentially. The latest offset will be cached in memory, and if there is no offset
     * cached in memory, scanner will start either from the earliest offset or from the latest
     * offset for each bucket according to the policy.
     *
     * <p>The timeout is shared by committed-offset lookup and waiting for fetched records.
     *
     * @param timeout the timeout to poll.
     * @return the result of poll.
     * @throws IllegalStateException if the scanner has neither an active consumer group
     *     subscription nor manually subscribed buckets.
     * @throws org.apache.fluss.exception.LogDecodeException if a log batch cannot be decoded. The
     *     exception provides a verified resume offset when available.
     */
    ScanRecords poll(Duration timeout);

    /**
     * Subscribe to the given table bucket in given offset dynamically. If the table bucket is
     * already subscribed, the offset will be updated.
     *
     * <p>Please use {@link #subscribe(long, int, long)} to subscribe a partitioned table.
     *
     * @param bucket the table bucket to subscribe.
     * @param offset the offset to start from.
     * @throws java.lang.IllegalStateException if the table is a partitioned table.
     */
    void subscribe(int bucket, long offset);

    /**
     * Subscribe to the given non-partitioned table bucket starting from the consumer group's
     * committed offset. If no offset has been committed for the bucket, the configured {@code
     * client.consumer.auto-offset-reset} policy (default {@code earliest}) is applied.
     *
     * @param bucket the table bucket to subscribe.
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void subscribeFromCommittedOffset(int bucket);

    /**
     * Subscribe to the given table buckets from beginning dynamically. If the table bucket is
     * already subscribed, the start offset will be updated.
     *
     * <p>It equals to call {@link #subscribe(int, long)} with offset {@link #EARLIEST_OFFSET} for
     * the subscribed bucket.
     *
     * <p>Please use {@link #subscribeFromBeginning(long, int)} to subscribe a partitioned table.
     *
     * @param bucket the table bucket to subscribe.
     * @throws java.lang.IllegalStateException if the table is a partitioned table.
     */
    default void subscribeFromBeginning(int bucket) {
        subscribe(bucket, EARLIEST_OFFSET);
    }

    /**
     * Subscribe to the given partitioned table bucket in given offset dynamically. If the table
     * bucket is already subscribed, the offset will be updated.
     *
     * <p>Please use {@link #subscribe(int, long)} to subscribe a non-partitioned table.
     *
     * @param partitionId the partition id of the table partition to subscribe.
     * @param bucket the table bucket to subscribe.
     * @param offset the offset to start from.
     * @throws java.lang.IllegalStateException if the table is a non-partitioned table.
     */
    void subscribe(long partitionId, int bucket, long offset);

    /**
     * Subscribe to the given partitioned table bucket starting from the consumer group's committed
     * offset. If no offset has been committed for the bucket, the configured {@code
     * client.consumer.auto-offset-reset} policy (default {@code earliest}) is applied.
     *
     * @param partitionId the partition id of the table partition to subscribe.
     * @param bucket the table bucket to subscribe.
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void subscribeFromCommittedOffset(long partitionId, int bucket);

    /**
     * Unsubscribe from the given bucket of given partition dynamically.
     *
     * @param partitionId the partition id of the table partition to unsubscribe.
     * @param bucket the table bucket to unsubscribe.
     * @throws java.lang.IllegalStateException if the table is a non-partitioned table.
     */
    void unsubscribe(long partitionId, int bucket);

    /**
     * Unsubscribe from the given bucket of a non-partitioned table dynamically.
     *
     * <p>Please use {@link #unsubscribe(long, int)} to unsubscribe a partitioned table.
     *
     * @param bucket the table bucket to unsubscribe.
     * @throws java.lang.IllegalStateException if the table is a partitioned table.
     */
    void unsubscribe(int bucket);

    /**
     * Subscribe to the given partitioned table bucket from beginning dynamically. If the table
     * bucket is already subscribed, the start offset will be updated.
     *
     * <p>It equals to call {@link #subscribe(long, int, long)} with offset {@link #EARLIEST_OFFSET}
     * for the subscribed bucket.
     *
     * <p>Please use {@link #subscribeFromBeginning(int)} to subscribe a non-partitioned table.
     *
     * @param bucket the table bucket to subscribe.
     * @throws java.lang.IllegalStateException if the table is a non-partitioned table.
     */
    default void subscribeFromBeginning(long partitionId, int bucket) {
        subscribe(partitionId, bucket, EARLIEST_OFFSET);
    }

    /**
     * Synchronously commits all offsets consumed so far by this scanner to its consumer group,
     * using the default API timeout.
     *
     * @throws org.apache.fluss.exception.TimeoutException if the commit does not finish in time.
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void commitSync();

    /**
     * Synchronously commits all offsets consumed so far by this scanner to its consumer group.
     *
     * @param timeout the maximum time to wait for the commit to finish.
     * @throws org.apache.fluss.exception.TimeoutException if the commit does not finish in time.
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void commitSync(Duration timeout);

    /**
     * Synchronously commits the given offsets to this scanner's consumer group, using the default
     * API timeout.
     *
     * @param offsets the offsets to commit, keyed by table bucket.
     * @throws org.apache.fluss.exception.TimeoutException if the commit does not finish in time.
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void commitSync(Map<TableBucket, OffsetMetadata> offsets);

    /**
     * Synchronously commits the given offsets to this scanner's consumer group.
     *
     * @param offsets the offsets to commit, keyed by table bucket.
     * @param timeout the maximum time to wait for the commit to finish.
     * @throws org.apache.fluss.exception.TimeoutException if the commit does not finish in time.
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void commitSync(Map<TableBucket, OffsetMetadata> offsets, Duration timeout);

    /**
     * Asynchronously commits all offsets consumed so far by this scanner to its consumer group. The
     * scanner logs failures at error level when it processes the commit result.
     *
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void commitAsync();

    /**
     * Asynchronously commits all offsets consumed so far by this scanner to its consumer group.
     *
     * @param callback the callback to invoke on a later scanner call, or {@code null} to log
     *     failures at error level when the scanner processes the result.
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void commitAsync(OffsetCommitCallback callback);

    /**
     * Asynchronously commits the given offsets to this scanner's consumer group.
     *
     * @param offsets the offsets to commit, keyed by table bucket. The request and callback use
     *     this map directly. Pass a copy if you plan to modify the original.
     * @param callback the callback to invoke on a later scanner call, or {@code null} to log
     *     failures at error level when the scanner processes the result.
     * @throws org.apache.fluss.exception.InvalidConsumerGroupIdException if no consumer group id is
     *     configured.
     */
    void commitAsync(Map<TableBucket, OffsetMetadata> offsets, OffsetCommitCallback callback);

    /**
     * Wake up the log scanner in case the fetcher thread in log scanner is blocking in {@link
     * #poll(Duration timeout)}.
     */
    void wakeup();
}
