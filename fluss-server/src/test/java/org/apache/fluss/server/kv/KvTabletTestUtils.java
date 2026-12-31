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
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.server.kv.autoinc.AutoIncrementManager;
import org.apache.fluss.server.kv.autoinc.TestingSequenceGeneratorFactory;
import org.apache.fluss.server.kv.deletionvectors.DeletionVectorManager;
import org.apache.fluss.server.kv.rowmerger.RowMerger;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.LogTestUtils;
import org.apache.fluss.server.metrics.group.TestingMetricGroups;
import org.apache.fluss.shaded.arrow.org.apache.arrow.memory.RootAllocator;
import org.apache.fluss.utils.clock.Clock;
import org.apache.fluss.utils.clock.SystemClock;
import org.apache.fluss.utils.concurrent.FlussScheduler;

import javax.annotation.Nullable;

import java.io.File;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.fluss.compression.ArrowCompressionInfo.DEFAULT_COMPRESSION;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.common.CommonTestUtils.waitUntil;

/** Test utilities for {@link KvTablet}. */
public class KvTabletTestUtils {

    private KvTabletTestUtils() {}

    /**
     * Requests an asynchronous flush of the pre-write buffer up to the given offset and blocks
     * until {@link KvTablet#getFlushedLogOffset()} has reached it or the flush failed.
     *
     * <p>{@code Long.MAX_VALUE} means "flush everything" and is resolved to the current local log
     * end offset so that {@code flushedLogOffset} is never poisoned with an unreachable target.
     */
    public static void flushAndWait(KvTablet tablet, long exclusiveUpToLogOffset) {
        long targetOffset =
                exclusiveUpToLogOffset == Long.MAX_VALUE
                        ? tablet.localLogEndOffset()
                        : exclusiveUpToLogOffset;

        AtomicReference<Throwable> failure = new AtomicReference<>();
        tablet.requestFlush(targetOffset, failure::set);

        waitUntil(
                () -> failure.get() != null || tablet.getFlushedLogOffset() >= targetOffset,
                Duration.ofSeconds(30),
                String.format(
                        "KV flush did not reach offset %s for %s",
                        targetOffset, tablet.getTableBucket()));

        Throwable cause = failure.get();
        if (cause != null) {
            throw new AssertionError("KV flush failed for " + tablet.getTableBucket(), cause);
        }
    }

    public static LogTablet createLogTablet(
            File tempDir, Configuration conf, PhysicalTablePath path) throws Exception {
        return LogTablet.create(
                tempDir,
                path,
                LogTestUtils.makeRandomLogTabletDir(
                        tempDir, path.getDatabaseName(), 1L, path.getTableName()),
                conf,
                new AtomicBoolean(
                        conf.get(ConfigOptions.LOG_RETENTION_ROLL_ACTIVE_SEGMENT_ENABLED)),
                TestingMetricGroups.TABLET_SERVER_METRICS,
                0,
                new FlussScheduler(1),
                LogFormat.ARROW,
                1,
                true,
                SystemClock.getInstance(),
                true);
    }

    /** Creates deletion vectors without background tasks, or returns null if the table has none. */
    @Nullable
    public static DeletionVectorManager.Factory createDeletionVectorManagerFactory(
            TableConfig tableConfig, LogTablet log, File kvTabletDir) {
        if (!tableConfig.isDeletionVectorsEnabled()) {
            return null;
        }
        return (blockCache, writeBufferManager) ->
                DeletionVectorManager.open(
                        log.getTableBucket(),
                        kvTabletDir,
                        blockCache,
                        writeBufferManager,
                        log::getHighWatermark,
                        null,
                        null,
                        null);
    }

    static KvTablet createKvTablet(
            File tempDir,
            Configuration conf,
            TableInfo info,
            LogTablet log,
            KvFlushScheduler scheduler,
            RootAllocator allocator,
            Clock clock)
            throws Exception {
        return createKvTablet(
                tempDir,
                conf,
                info,
                log,
                scheduler,
                allocator,
                clock,
                new TestingSchemaGetter(DEFAULT_SCHEMA_ID, info.getSchema()));
    }

    static KvTablet createKvTablet(
            File tempDir,
            Configuration conf,
            TableInfo info,
            LogTablet log,
            KvFlushScheduler scheduler,
            RootAllocator allocator,
            Clock clock,
            TestingSchemaGetter schemas)
            throws Exception {
        TableConfig tableConfig = info.getTableConfig();
        return KvTablet.create(
                PhysicalTablePath.of(info.getTablePath()),
                log.getTableBucket(),
                log,
                new File(tempDir, "kv"),
                conf,
                TestingMetricGroups.TABLET_SERVER_METRICS,
                allocator,
                new TestingMemorySegmentPool(10 * 1024),
                KvFormat.COMPACTED,
                RowMerger.create(tableConfig, KvFormat.COMPACTED, schemas),
                DEFAULT_COMPRESSION,
                schemas,
                tableConfig.getChangelogImage(),
                KvManager.getDefaultRateLimiter(),
                null,
                null,
                null,
                null,
                scheduler,
                null,
                null,
                new AutoIncrementManager(
                        schemas,
                        info.getTablePath(),
                        tableConfig,
                        new TestingSequenceGeneratorFactory()),
                clock,
                info,
                null);
    }
}
