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

package org.apache.fluss.flink.procedure;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.flink.sink.testutils.TestAdminAdapter;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TablePath;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DropIndexProcedure}. */
class DropIndexProcedureTest {

    @Test
    void testDropIndexProcedure() throws Exception {
        DropIndexProcedure procedure = new DropIndexProcedure();
        CompletableFuture<Void> called = new CompletableFuture<>();
        TestAdminAdapter admin =
                new TestAdminAdapter() {
                    @Override
                    public CompletableFuture<Void> alterTable(
                            TablePath path, List<TableChange> changes, boolean ignoreIfNotExists) {
                        assertThat(called.complete(null)).isTrue();
                        assertThat(path).isEqualTo(TablePath.of("default_db", "orders"));
                        assertThat(changes).containsExactly(TableChange.dropIndex("idx_user"));
                        assertThat(ignoreIfNotExists).isFalse();
                        return called;
                    }
                };
        procedure.withContext(
                new FlussProcedureContext(
                        admin,
                        "default_db",
                        new Configuration(),
                        Collections.emptyMap(),
                        getClass().getClassLoader()));

        for (String name : new String[] {null, "", " "}) {
            assertThatThrownBy(() -> procedure.call(null, "orders", name))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> procedure.call(null, "orders$index$idx_user", "idx_user"))
                .isInstanceOf(InvalidTableException.class);
        assertThat(called).isNotDone();

        assertThat(procedure.call(null, "orders", "idx_user")).containsExactly("success");
        assertThat(called).isDone();
    }
}
