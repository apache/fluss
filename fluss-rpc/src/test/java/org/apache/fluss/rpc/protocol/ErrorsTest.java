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

import org.apache.fluss.exception.InvalidRecordException;
import org.apache.fluss.exception.InvalidRequestException;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link Errors}. */
class ErrorsTest {

    @Test
    void testWriteErrorCodesRoundTrip() {
        Errors invalidRequest = Errors.forException(new InvalidRequestException("invalid request"));
        Errors invalidRecord = Errors.forException(new InvalidRecordException("invalid record"));

        assertThat(invalidRequest.code()).isEqualTo(81);
        assertThat(invalidRecord.code()).isEqualTo(88);
        assertThat(Errors.forCode(81).exception("invalid request"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage("invalid request");
        assertThat(Errors.forCode(88).exception("invalid record"))
                .isInstanceOf(InvalidRecordException.class)
                .hasMessage("invalid record");
    }

    @Test
    void testErrorCodesAreContinuous() {
        int[] codes = Arrays.stream(Errors.values()).mapToInt(Errors::code).sorted().toArray();
        // Include UNKNOWN_SERVER_ERROR (-1) and NONE (0).
        assertThat(codes).containsExactly(IntStream.range(-1, -1 + codes.length).toArray());
    }
}
