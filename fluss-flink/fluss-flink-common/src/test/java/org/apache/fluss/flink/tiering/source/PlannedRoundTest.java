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

package org.apache.fluss.flink.tiering.source;

import org.apache.fluss.client.tiering.TieringLogSplit;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;
import org.apache.fluss.utils.concurrent.FutureUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PlannedRound} and the {@link RoundView} of its leader's answer. */
class PlannedRoundTest {

    private static final TablePath TABLE = TablePath.of("db", "t");
    private static final TableBucket BUCKET = new TableBucket(1L, 0);
    private static final long SNAPSHOT = 7L;

    // a round of just over a million offsets that starts and ends inside the bitmap's chunks
    private static final long MASKED_START = 12_345;
    private static final long MASKED_END = MASKED_START + 1_000_003;

    // 0 +I k1, 1 +I k2, 2 -U k1, 3 +U k1, 4 -D k2, 5 +I k3, 6 -U k3, 7 +U k3, 8 +I k4
    private static final ChangeType[] ROUND = {
        ChangeType.INSERT,
        ChangeType.INSERT,
        ChangeType.UPDATE_BEFORE,
        ChangeType.UPDATE_AFTER,
        ChangeType.DELETE,
        ChangeType.INSERT,
        ChangeType.UPDATE_BEFORE,
        ChangeType.UPDATE_AFTER,
        ChangeType.INSERT
    };

    @Test
    void testARoundReadWholeCompletes() throws Exception {
        assertThat(read(offsets())).isEqualTo("written [3, 4, 7, 8]");
    }

    /**
     * A record the reader got twice keeps the round from completing: a masked +I, a +U the round
     * writes, a -D, or the round's last record.
     */
    @ParameterizedTest
    @ValueSource(longs = {1, 3, 4, 8})
    void testARoundThatGetsARecordTwiceDoesNotComplete(long twice) throws Exception {
        List<Long> offsets = offsets();
        offsets.add(offsets.indexOf(twice) + 1, twice);
        assertThat(read(offsets)).isEqualTo("read out of order");
    }

    /** Records the reader got out of order keep the round from completing. */
    @Test
    void testARoundThatGetsRecordsOutOfOrderDoesNotComplete() throws Exception {
        List<Long> offsets = offsets();
        // k3's -U at 6 before its +I at 5
        Collections.swap(offsets, 5, 6);
        assertThat(read(offsets)).isEqualTo("read out of order");
    }

    /** The answer's log end is the round's end, even past the end the round was planned at. */
    @Test
    void testTheAnswerEndsTheRound() throws Exception {
        PlannedRound round = new PlannedRound(split(0, 5), 0);
        takeAnswer(round, answer(SNAPSHOT, 0, ROUND.length, 0L, 1L, 5L));
        assertThat(round.split())
                .isEqualTo(
                        TieringLogSplit.plannedRound(
                                TABLE, BUCKET, null, 0, ROUND.length, SNAPSHOT));
    }

    /**
     * The next attempt drops the previous answer, waits to fetch a new one, and reads the round's
     * records again from its start.
     */
    @Test
    void testARoundReadAgainReadsItsRecordsAfresh() throws Exception {
        PlannedRound round = maskedRound();
        round.subscribed(true);
        // the first attempt reads part of the round
        for (long offset = 0; offset < 5; offset++) {
            round.read(offset, 0);
        }
        assertThat(round.attemptAgain(0)).isEqualTo(2);
        assertThat(round.attempt()).isEqualTo(2);
        assertThat(round.mask()).isNull();
        assertThat(round.subscribed()).isFalse();
        assertThat(round.waitsToFetch()).isTrue();

        takeAnswer(round, answer(SNAPSHOT, 0, ROUND.length, 0L, 1L, 5L));
        for (long offset = 0; offset < ROUND.length; offset++) {
            round.read(offset, 0);
        }
        assertThat(round.readInOrder()).isTrue();
    }

    /**
     * An answer for a different round is a mismatch, which the round's next attempt handles; it is
     * not a failed fetch.
     */
    @Test
    void testAMismatchedAnswerIsNotAFailedFetch() throws Exception {
        PlannedRound round = new PlannedRound(split(0, ROUND.length), 0);
        round.startFetch(CompletableFuture.completedFuture(answer(8, 0, ROUND.length)), 0);
        assertThat(round.failure()).isNull();
        assertThatThrownBy(() -> round.tryTakeMask(0))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining("snapshot 8");
        assertThat(round.mask()).isNull();
    }

    /** A failed fetch starts again after a growing backoff. */
    @Test
    void testAFailedFetchStartsAgainAfterAGrowingBackoff() throws Exception {
        PlannedRound round = new PlannedRound(split(0, ROUND.length), 0);
        NotLeaderOrFollowerException moved = new NotLeaderOrFollowerException("moved");
        round.startFetch(FutureUtils.completedExceptionally(moved), 0);
        assertThat(round.failure()).isSameAs(moved);
        assertThat(round.tryTakeMask(0)).isFalse();

        // 200 ms, then 400 ms, each with up to 20% jitter
        assertThat(round.fetchAgainAtMs()).isEqualTo(Long.MAX_VALUE);
        assertThat(round.mayFetchAgain(1_000)).isFalse();
        assertThat(round.fetchAgainAtMs()).isBetween(1_160L, 1_240L);
        assertThat(round.mayFetchAgain(1_240)).isTrue();
        round.fetchAgain(FutureUtils.completedExceptionally(moved));
        assertThat(round.mayFetchAgain(2_000)).isFalse();
        assertThat(round.fetchAgainAtMs()).isBetween(2_320L, 2_480L);
    }

    /**
     * Each attempt's writer gets the deletes of its own answer once: the round drops them when it
     * hands them over, and the next attempt waits for a new answer.
     */
    @Test
    void testTheDeletesAreFedOncePerAttempt() throws Exception {
        PlannedRound round = new PlannedRound(split(0, ROUND.length), 0);
        GetDeletionVectorsResponse answer = answer(SNAPSHOT, 0, ROUND.length);
        byte[] positions = bitmap(1L, 2L);
        answer.addLakeDvEntry().setFilePath("f1").setDeletedPositionsBitmap(positions);
        takeAnswer(round, answer);
        assertThat(round.hasDeletesToFeed()).isTrue();
        Map<String, byte[]> deletes = round.takeDeletes();
        assertThat(deletes).containsOnlyKeys("f1");
        assertThat(deletes.get("f1")).isEqualTo(positions);
        assertThat(round.deletesFed()).isTrue();
        assertThat(round.hasDeletesToFeed()).isFalse();
        assertThat(round.takeDeletes()).isEmpty();
        round.feedFailed(new IllegalStateException("cannot write"));

        round.attemptAgain(0);
        assertThat(round.deletesFed()).isFalse();
        assertThat(round.hasDeletesToFeed()).isFalse();
        assertThat(round.feedFailure()).isNull();
        takeAnswer(round, answer);
        assertThat(round.hasDeletesToFeed()).isTrue();
    }

    /**
     * While its answer is being fetched, a round holds the most heap a mask may take. Then it holds
     * what its mask and deletes take, but not the answer itself, and nothing once its next attempt
     * is waiting or it is released.
     */
    @Test
    void testTheHeapOfARoundsAnswer() throws Exception {
        TieringLogSplit split = split(0, ROUND.length);
        PlannedRound round = new PlannedRound(split, 0);
        assertThat(round.waitsToFetch()).isTrue();
        assertThat(round.maskBytes()).isZero();
        assertThat(round.tryTakeMask(0)).isFalse();

        CompletableFuture<GetDeletionVectorsResponse> fetched = new CompletableFuture<>();
        round.startFetch(fetched, 0);
        assertThat(round.waitsToFetch()).isFalse();
        assertThat(round.maskBytes()).isEqualTo(PlannedRound.maxMaskBytes(split));
        assertThat(round.tryTakeMask(0)).isFalse();

        GetDeletionVectorsResponse answer = answer(SNAPSHOT, 0, ROUND.length, 0L, 1L, 5L);
        byte[] positions = bitmap(3L);
        answer.addLakeDvEntry().setFilePath("f1").setDeletedPositionsBitmap(positions);
        fetched.complete(answer);
        assertThat(round.tryTakeMask(0)).isTrue();
        assertThat(round.fetch()).isNull();
        assertThat(round.waitsToFetch()).isFalse();
        long maskBytes = round.mask().bytes();
        assertThat(maskBytes).isPositive();
        assertThat(round.maskBytes()).isEqualTo(maskBytes + positions.length);
        round.takeDeletes();
        assertThat(round.maskBytes()).isEqualTo(maskBytes);
        round.attemptAgain(0);
        assertThat(round.maskBytes()).isZero();

        takeAnswer(round, answer);
        round.release();
        assertThat(round.maskBytes()).isZero();
        assertThat(round.hasDeletesToFeed()).isFalse();
    }

    /**
     * Masks of any density take at most the heap the reader reserves for them before the fetch.
     * Every {@code every}-th offset is masked: 1 masks every offset; 2 and 3 are dense; 16 and 17
     * give 4,096 and just under 4,096 offsets per 65,536, where the bitmap switches between its two
     * kinds of chunks; 4,096 is sparse; 70,000 is fewer than one per chunk.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 16, 17, 4096, 70_000})
    void testAMaskTakesAtMostTheHeapHeldForIt(int every) {
        Roaring64Bitmap offsets = new Roaring64Bitmap();
        for (long offset = MASKED_START; offset < MASKED_END; offset += every) {
            offsets.addLong(offset);
        }
        assertFitsTheHeapHeldForIt(offsets);
    }

    /** A mask of randomly masked offsets also fits the heap the reader reserves for it. */
    @Test
    void testARandomMaskTakesAtMostTheHeapHeldForIt() {
        Roaring64Bitmap offsets = new Roaring64Bitmap();
        Random random = new Random(0);
        for (long offset = MASKED_START; offset < MASKED_END; offset++) {
            if (random.nextInt(3) == 0) {
                offsets.addLong(offset);
            }
        }
        assertFitsTheHeapHeldForIt(offsets);
    }

    /**
     * The answer's masks are the round's log mask and deletes. The answer may end at the round's
     * start.
     */
    @Test
    void testTheAnswerIsTheRound() throws Exception {
        TieringLogSplit split = split(10, 30);
        GetDeletionVectorsResponse answer = answer(SNAPSHOT, 10, 40, 11L, 12L, 39L);
        answer.addLakeDvEntry().setFilePath("f1").setDeletedPositionsBitmap(bitmap(3L, 4L));
        answer.addLakeDvEntry().setFilePath("f2").setDeletedPositionsBitmap(bitmap(0L));
        RoundView view = RoundView.of(split, answer);
        assertThat(view.end).isEqualTo(40);
        assertThat(view.mask.toArray()).containsExactly(11L, 12L, 39L);
        assertThat(view.deletes).containsOnlyKeys("f1", "f2");
        assertThat(RoundView.deserialize(BUCKET, "f1", view.deletes.get("f1")).toArray())
                .containsExactly(3L, 4L);

        RoundView unmasked = RoundView.of(split, answer(SNAPSHOT, 10, 20));
        assertThat(unmasked.mask.isEmpty()).isTrue();
        assertThat(unmasked.deletes).isEmpty();
        assertThat(RoundView.of(split, answer(SNAPSHOT, 10, 10)).end).isEqualTo(10);
    }

    /** The request for a round's answer names the round's snapshot. */
    @Test
    void testTheRequestNamesTheRoundsSnapshot() {
        TieringLogSplit split = split(10, 30);
        assertThat(RoundView.request(split).getRequestedSnapshotId()).isEqualTo(SNAPSHOT);
        assertThat(RoundView.request(split).hasPartitionId()).isFalse();
    }

    /**
     * An answer for another snapshot or start offset, or one that masks outside [o, h), is not for
     * the round.
     */
    @Test
    void testAnAnswerNotOfTheRoundIsAMismatch() throws Exception {
        assertMismatch(answer(8, 10, 30), "snapshot 8 from 10 to 30, not snapshot 7 from 10");
        assertMismatch(answer(SNAPSHOT, 0, 30), "from 0");
        assertMismatch(answer(SNAPSHOT, 10, 9), "to 9");
        assertMismatch(answer(SNAPSHOT, 10, 30, 9L), "masks offsets from 9");
        assertMismatch(answer(SNAPSHOT, 10, 30, 30L), "to 30, outside [10, 30)");
        assertMismatch(
                answer(SNAPSHOT, 10, 30).setLogDvBitmap(new byte[] {1, 2, 3}),
                "its log mask is not a bitmap");
        GetDeletionVectorsResponse twice = answer(SNAPSHOT, 10, 30);
        twice.addLakeDvEntry().setFilePath("f1").setDeletedPositionsBitmap(bitmap(1L));
        twice.addLakeDvEntry().setFilePath("f1").setDeletedPositionsBitmap(bitmap(2L));
        assertMismatch(twice, "names data file f1 twice");
    }

    /** Returns a leader's answer for {@code snapshot} and the log in [start, end). */
    static GetDeletionVectorsResponse answer(long snapshot, long start, long end, Long... masked)
            throws IOException {
        GetDeletionVectorsResponse answer =
                new GetDeletionVectorsResponse()
                        .setReadableSnapshotId(snapshot)
                        .setLogStartOffset(start)
                        .setLogEndOffset(end);
        if (masked.length > 0) {
            answer.setLogDvBitmap(bitmap(masked));
        }
        return answer;
    }

    /** Returns a serialized bitmap of {@code values}, as the leader sends it. */
    static byte[] bitmap(Long... values) throws IOException {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        for (long value : values) {
            bitmap.addLong(value);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        bitmap.serialize(new DataOutputStream(out));
        return out.toByteArray();
    }

    private static void assertFitsTheHeapHeldForIt(Roaring64Bitmap offsets) {
        RoundMask mask = new RoundMask(BUCKET, offsets);
        assertThat(mask.bytes())
                .isLessThanOrEqualTo(PlannedRound.maxMaskBytes(split(MASKED_START, MASKED_END)));
    }

    private static void assertMismatch(GetDeletionVectorsResponse answer, String what) {
        assertThatThrownBy(() -> RoundView.of(split(10, 30), answer))
                .isInstanceOf(DeletionVectorsMismatchException.class)
                .hasMessageContaining(what);
    }

    /**
     * Reads the round's records at the given offsets as the reader does, and returns how the round
     * ends: written through its mask, or why not.
     */
    private static String read(List<Long> offsets) throws Exception {
        PlannedRound round = maskedRound();
        RoundMask mask = round.mask();
        List<Long> written = new ArrayList<>();
        for (long offset : offsets) {
            round.read(offset, 0);
            if (mask.pass(offset, ROUND[(int) offset])) {
                written.add(offset);
            }
        }
        if (!round.readInOrder()) {
            return "read out of order";
        }
        mask.finish();
        return "written " + written;
    }

    /**
     * Returns the round, through its leader's mask: k1 at 0, k2 at 1 and k3 at 5 are superseded.
     */
    private static PlannedRound maskedRound() throws Exception {
        PlannedRound round = new PlannedRound(split(0, ROUND.length), 0);
        takeAnswer(round, answer(SNAPSHOT, 0, ROUND.length, 0L, 1L, 5L));
        return round;
    }

    private static void takeAnswer(PlannedRound round, GetDeletionVectorsResponse answer)
            throws Exception {
        round.startFetch(CompletableFuture.completedFuture(answer), 0);
        assertThat(round.tryTakeMask(0)).isTrue();
        assertThat(round.mask()).isNotNull();
    }

    private static List<Long> offsets() {
        List<Long> offsets = new ArrayList<>();
        for (long offset = 0; offset < ROUND.length; offset++) {
            offsets.add(offset);
        }
        return offsets;
    }

    private static TieringLogSplit split(long start, long end) {
        return TieringLogSplit.plannedRound(TABLE, BUCKET, null, start, end, SNAPSHOT);
    }
}
