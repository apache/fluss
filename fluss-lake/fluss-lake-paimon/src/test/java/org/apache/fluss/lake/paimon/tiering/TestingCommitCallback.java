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

package org.apache.fluss.lake.paimon.tiering;

import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.table.sink.CommitCallback;

import java.util.ArrayList;
import java.util.List;

/**
 * A Paimon {@link CommitCallback} configured by users to verify that Fluss tiering keeps the
 * callbacks configured on a Paimon table and still passes their parameters.
 */
public class TestingCommitCallback implements CommitCallback {

    /** The parameter passed to the {@link #TestingCommitCallback(String)} constructor. */
    public static final String PARAM = "fluss-tiering-test-param";

    private static final List<Long> COMMITTED_SNAPSHOT_IDS = new ArrayList<>();
    private static final List<String> INSTANCE_PARAMS = new ArrayList<>();

    private final String param;

    public TestingCommitCallback() {
        this(null);
    }

    public TestingCommitCallback(String param) {
        this.param = param;
        synchronized (INSTANCE_PARAMS) {
            INSTANCE_PARAMS.add(String.valueOf(param));
        }
    }

    /** Clears all records collected by this callback. */
    public static void reset() {
        synchronized (COMMITTED_SNAPSHOT_IDS) {
            COMMITTED_SNAPSHOT_IDS.clear();
        }
        synchronized (INSTANCE_PARAMS) {
            INSTANCE_PARAMS.clear();
        }
    }

    /** Returns the snapshot ids received via {@link #call(Context)} since the last reset. */
    public static List<Long> committedSnapshotIds() {
        synchronized (COMMITTED_SNAPSHOT_IDS) {
            return new ArrayList<>(COMMITTED_SNAPSHOT_IDS);
        }
    }

    /** Returns the parameters used to instantiate this callback since the last reset. */
    public static List<String> instanceParams() {
        synchronized (INSTANCE_PARAMS) {
            return new ArrayList<>(INSTANCE_PARAMS);
        }
    }

    @Override
    public void call(Context context) {
        synchronized (COMMITTED_SNAPSHOT_IDS) {
            COMMITTED_SNAPSHOT_IDS.add(context.snapshot.id());
        }
    }

    @Override
    public void retry(ManifestCommittable committable) {
        // do-nothing
    }

    @Override
    public void close() {
        // do-nothing
    }
}
