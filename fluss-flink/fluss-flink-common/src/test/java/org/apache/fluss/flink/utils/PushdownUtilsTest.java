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

package org.apache.fluss.flink.utils;

import org.apache.fluss.exception.FlussRuntimeException;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.LookupFunction;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link PushdownUtils}. */
class PushdownUtilsTest {

    @Test
    void testQuerySingleRowClosesLookupFunction() {
        FakeLookupFunction lookupFunction = new FakeLookupFunction(false, false);

        Collection<RowData> result =
                PushdownUtils.querySingleRow(lookupFunction, GenericRowData.of(1));

        assertThat(result).hasSize(1);
        assertThat(lookupFunction.closed).isTrue();
    }

    @Test
    void testQuerySingleRowClosesLookupFunctionWhenLookupFails() {
        FakeLookupFunction lookupFunction = new FakeLookupFunction(false, true);

        assertThatThrownBy(() -> PushdownUtils.querySingleRow(lookupFunction, GenericRowData.of(1)))
                .isInstanceOf(FlussRuntimeException.class);
        assertThat(lookupFunction.closed).isTrue();
    }

    @Test
    void testQuerySingleRowClosesLookupFunctionWhenOpenFails() {
        FakeLookupFunction lookupFunction = new FakeLookupFunction(true, false);

        assertThatThrownBy(() -> PushdownUtils.querySingleRow(lookupFunction, GenericRowData.of(1)))
                .isInstanceOf(FlussRuntimeException.class);
        assertThat(lookupFunction.closed).isTrue();
    }

    private static class FakeLookupFunction extends LookupFunction {

        private final boolean failOpen;
        private final boolean failLookup;
        private boolean closed;

        private FakeLookupFunction(boolean failOpen, boolean failLookup) {
            this.failOpen = failOpen;
            this.failLookup = failLookup;
        }

        @Override
        public void open(FunctionContext context) {
            if (failOpen) {
                throw new RuntimeException("open failed");
            }
        }

        @Override
        public Collection<RowData> lookup(RowData keyRow) {
            if (failLookup) {
                throw new RuntimeException("lookup failed");
            }
            return Collections.singletonList(GenericRowData.of(1));
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
