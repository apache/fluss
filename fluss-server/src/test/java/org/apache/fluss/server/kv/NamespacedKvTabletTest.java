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

package org.apache.fluss.server.kv;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.StorageBackpressureException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.KvRecordTestUtils;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.KvNamespace;
import org.apache.fluss.server.TabletManagerBase;
import org.apache.fluss.server.entity.NotifyLeaderAndIsrData;
import org.apache.fluss.server.kv.scan.ScannerContext;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.replica.ReplicaTestBase;
import org.apache.fluss.server.zk.data.LeaderAndIsr;
import org.apache.fluss.types.RowType;

import org.junit.jupiter.api.Test;

import java.nio.channels.ClosedChannelException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.apache.fluss.record.TestData.DATA1_PHYSICAL_TABLE_PATH_PK;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID_PK;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH_PK;
import static org.apache.fluss.server.kv.KvTabletTestUtils.flushAndWait;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests mixed namespace writes, DATA read isolation, and write admission and rollback. */
class NamespacedKvTabletTest extends ReplicaTestBase {
    private final RowType baseRowType = DATA1_SCHEMA_PK.getRowType();
    private final KvRecordTestUtils.KvRecordBatchFactory kvRecordBatchFactory =
            KvRecordTestUtils.KvRecordBatchFactory.of((short) 1);
    private final KvRecordTestUtils.KvRecordFactory kvRecordFactory =
            KvRecordTestUtils.KvRecordFactory.of(baseRowType);
    private KvTablet kvTablet;
    private LogTablet logTablet;

    private void initNamespacedKvTablet() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(ConfigOptions.TABLE_KV_KEY_LAYOUT.key(), "NAMESPACED");
        properties.put(ConfigOptions.TABLE_LOG_FORMAT.key(), "COMPACTED");
        registerTableInZkClient(
                DATA1_TABLE_PATH_PK,
                DATA1_SCHEMA_PK,
                DATA1_TABLE_ID_PK,
                Collections.singletonList("a"),
                properties);
        TableInfo info = TabletManagerBase.getTableInfo(zkClient, DATA1_TABLE_PATH_PK);
        TableBucket bucket = new TableBucket(DATA1_TABLE_ID_PK, 1);
        Replica replica = makeReplica(DATA1_PHYSICAL_TABLE_PATH_PK, bucket, true, null, info);
        replica.makeLeader(
                new NotifyLeaderAndIsrData(
                        DATA1_PHYSICAL_TABLE_PATH_PK,
                        bucket,
                        Collections.singletonList(TABLET_SERVER_ID),
                        new LeaderAndIsr(
                                TABLET_SERVER_ID,
                                0,
                                Collections.singletonList(TABLET_SERVER_ID),
                                Collections.emptyList(),
                                0,
                                0),
                        3,
                        0L));
        kvTablet = replica.getKvTablet();
        logTablet = replica.getLogTablet();
    }

    @Test
    void testNamespacedAdmissionAndAppendRollback() throws Exception {
        conf.set(ConfigOptions.KV_WRITE_BUFFER_SIZE, MemorySize.parse("1kb"));
        initNamespacedKvTablet();
        char[] chars = new char[64 * 1024];
        Arrays.fill(chars, 'x');
        assertThatThrownBy(
                        () ->
                                kvTablet.putInternalAsLeader(
                                        Collections.singletonList(
                                                new KvMutation(
                                                        KvNamespace.DATA,
                                                        ChangeType.INSERT,
                                                        compactedRow(
                                                                baseRowType,
                                                                new Object[] {
                                                                    1, new String(chars)
                                                                })))))
                .isInstanceOf(StorageBackpressureException.class);
        assertThat(logTablet.localLogEndOffset()).isZero();
        logTablet.activeLogSegment().getFileLogRecords().closeHandlers();
        KeyEncoder keys =
                KeyEncoder.ofPrimaryKeyEncoder(
                        baseRowType,
                        DATA1_SCHEMA_PK.getPrimaryKey().get().getColumnNames(),
                        new TableConfig(new Configuration()),
                        true);
        byte[] key = keys.encodeKey(compactedRow(baseRowType, new Object[] {1, "small"}));
        assertThatThrownBy(
                        () ->
                                kvTablet.putInternalAsLeader(
                                        Arrays.asList(
                                                new KvMutation(
                                                        KvNamespace.DATA,
                                                        ChangeType.INSERT,
                                                        compactedRow(
                                                                baseRowType,
                                                                new Object[] {1, "small"})),
                                                new KvMutation(
                                                        KvNamespace.INDEX_PROGRESS,
                                                        ChangeType.INSERT,
                                                        compactedRow(
                                                                KvNamespace.INDEX_PROGRESS
                                                                        .schema()
                                                                        .getRowType(),
                                                                new Object[] {1, 10L})))))
                .isInstanceOf(ClosedChannelException.class);
        assertThat(kvTablet.multiGetFromBufferOrKv(Collections.singletonList(key)).get(0)).isNull();
        assertThat(kvTablet.getRowCount()).isZero();
        assertThat(
                        kvTablet.lookupInternal(
                                        KvNamespace.INDEX_PROGRESS,
                                        compactedRow(
                                                KvNamespace.INDEX_PROGRESS.schema().getRowType(),
                                                new Object[] {1, 0L}))
                                .status())
                .isEqualTo(KvStateLookupResult.Status.NOT_FOUND);
    }

    @Test
    void testNamespacedMixedBatchAndDataReads() throws Exception {
        initNamespacedKvTablet();
        KvNamespace data = KvNamespace.DATA;
        KvNamespace progress = KvNamespace.INDEX_PROGRESS;
        kvTablet.putInternalAsLeader(
                Arrays.asList(
                        new KvMutation(
                                data,
                                ChangeType.INSERT,
                                compactedRow(baseRowType, new Object[] {1, "old"})),
                        new KvMutation(
                                progress,
                                ChangeType.INSERT,
                                compactedRow(
                                        progress.schema().getRowType(), new Object[] {1, 10L}))));
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.getRowCount()).isEqualTo(1);
        assertThat(kvTablet.limitScan(10)).hasSize(1);
        kvTablet.putInternalAsLeader(
                Arrays.asList(
                        new KvMutation(
                                data,
                                ChangeType.DELETE,
                                compactedRow(baseRowType, new Object[] {1, null})),
                        new KvMutation(
                                data,
                                ChangeType.INSERT,
                                compactedRow(baseRowType, new Object[] {2, "new"})),
                        new KvMutation(
                                progress,
                                ChangeType.UPDATE_AFTER,
                                compactedRow(
                                        progress.schema().getRowType(), new Object[] {1, 20L}))));
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.getRowCount()).isEqualTo(1);
        assertThat(kvTablet.limitScan(10)).hasSize(1);
        assertThat(kvTablet.prefixLookup(new byte[0])).hasSize(1);
        try (ScannerContext scan = kvTablet.openScan("namespaced-data", -1L, 0L).getContext()) {
            assertThat(scan).isNotNull();
            assertThat(scan.isValid()).isTrue();
            scan.advance();
            assertThat(scan.isValid()).isFalse();
        }

        kvTablet.putInternalAsLeader(
                Collections.singletonList(
                        new KvMutation(progress, ChangeType.DELETE, GenericRow.of(1, null))));
        assertThat(
                        kvTablet.lookupInternal(
                                        progress,
                                        compactedRow(
                                                progress.schema().getRowType(),
                                                new Object[] {1, 0L}))
                                .isDeleted())
                .isTrue();
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.getRowCount()).isEqualTo(1);
        assertThat(kvTablet.getRocksDBKv().limitScan(10)).hasSize(1);
        byte[] userKey = new byte[] {1, 2};
        kvTablet.putAsLeader(
                kvRecordBatchFactory.ofRecords(
                        kvRecordFactory.ofRecord(userKey, new Object[] {3, "ordinary"})),
                null);
        flushAndWait(kvTablet, logTablet.localLogEndOffset());
        assertThat(kvTablet.multiGet(Collections.singletonList(userKey)).get(0)).isNotNull();
        assertThat(kvTablet.getRocksDBKv().get(userKey)).isNull();
        assertThat(kvTablet.getRocksDBKv().get(new byte[] {0, 1, 2})).isNotNull();
    }
}
