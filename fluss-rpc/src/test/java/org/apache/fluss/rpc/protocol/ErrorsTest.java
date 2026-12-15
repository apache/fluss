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

package org.apache.fluss.rpc.protocol;

import org.apache.fluss.exception.ApiException;
import org.apache.fluss.exception.DeletionVectorsNotReadyException;
import org.apache.fluss.exception.DeletionVectorsTooLargeException;
import org.apache.fluss.exception.InvalidKvMutationException;
import org.apache.fluss.exception.InvalidRecordException;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.exception.StaleSnapshotException;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link Errors}. */
class ErrorsTest {

    @Test
    void testInvalidKvMutationErrorPreservesLegacyRecordMapping() {
        assertThat(Errors.forException(new InvalidKvMutationException("invalid mutation")))
                .isEqualTo(Errors.INVALID_KV_MUTATION);
        assertThat(Errors.forCode(89).exception("invalid mutation"))
                .isInstanceOf(InvalidKvMutationException.class)
                .hasMessage("invalid mutation");
        assertThat(Errors.forException(new InvalidRecordException("legacy record")))
                .isEqualTo(Errors.UNKNOWN_SERVER_ERROR);
    }

    @Test
    void testErrorCodesAreContinuous() {
        int[] codes = Arrays.stream(Errors.values()).mapToInt(Errors::code).sorted().toArray();
        // Include UNKNOWN_SERVER_ERROR (-1) and NONE (0).
        assertThat(codes).containsExactly(IntStream.range(-1, -1 + codes.length).toArray());
    }

    @Test
    void testDeletionVectorErrorsCrossTheRpc() {
        assertCrossesTheRpc(new DeletionVectorsNotReadyException("not ready"), 89, true);
        assertCrossesTheRpc(new StaleSnapshotException("stale"), 90, false);
        assertCrossesTheRpc(new DeletionVectorsTooLargeException("too large"), 91, false);
    }

    private static void assertCrossesTheRpc(ApiException error, int code, boolean retriable) {
        Errors errors = Errors.forException(error);
        assertThat(errors.code()).isEqualTo(code);
        ApiException received =
                ApiError.fromErrorMessage(ApiError.fromThrowable(error).toErrorResponse())
                        .exception();
        assertThat(received).isInstanceOf(error.getClass()).hasMessage(error.getMessage());
        assertThat(received instanceof RetriableException).isEqualTo(retriable);
    }
}
