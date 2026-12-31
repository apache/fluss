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

package org.apache.fluss.flink.sink.shuffle;

import org.apache.fluss.annotation.Internal;

import org.apache.flink.api.common.typeutils.TypeSerializer;

import java.util.Objects;

import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Carries either an input record or global shuffle statistics.
 *
 * @param <InputT> input record type
 * @param <K> shuffle key type
 */
@Internal
public class StatisticsOrRecord<InputT, K> {

    private DataStatistics<K> statistics;
    private InputT record;

    private StatisticsOrRecord(DataStatistics<K> statistics, InputT record) {
        checkArgument(
                record != null ^ statistics != null,
                "Expected exactly one of a record and statistics.");
        this.statistics = statistics;
        this.record = record;
    }

    public static <InputT, K> StatisticsOrRecord<InputT, K> fromRecord(InputT record) {
        return new StatisticsOrRecord<>(null, record);
    }

    public static <InputT, K> StatisticsOrRecord<InputT, K> fromStatistics(
            DataStatistics<K> statistics) {
        return new StatisticsOrRecord<>(statistics, null);
    }

    public static <InputT, K> StatisticsOrRecord<InputT, K> reuseRecord(
            StatisticsOrRecord<InputT, K> reuse, TypeSerializer<InputT> recordSerializer) {
        if (reuse.isRecord()) {
            return reuse;
        } else {
            // not reusable
            return StatisticsOrRecord.fromRecord(recordSerializer.createInstance());
        }
    }

    public static <InputT, K> StatisticsOrRecord<InputT, K> reuseStatistics(
            StatisticsOrRecord<InputT, K> reuse,
            TypeSerializer<DataStatistics<K>> statisticsSerializer) {
        if (reuse.isStatistics()) {
            return reuse;
        } else {
            // not reusable
            return StatisticsOrRecord.fromStatistics(statisticsSerializer.createInstance());
        }
    }

    boolean isStatistics() {
        return statistics != null;
    }

    public boolean isRecord() {
        return record != null;
    }

    public DataStatistics<K> statistics() {
        return statistics;
    }

    public void setStatistics(DataStatistics<K> newStatistics) {
        this.statistics = newStatistics;
    }

    public InputT record() {
        return record;
    }

    public void setRecord(InputT newRecord) {
        this.record = newRecord;
    }

    @Override
    public String toString() {
        return "StatisticsOrRecord{" + "statistics=" + statistics + ", record=" + record + '}';
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof StatisticsOrRecord)) {
            return false;
        }
        StatisticsOrRecord<?, ?> that = (StatisticsOrRecord<?, ?>) o;
        return Objects.equals(statistics, that.statistics) && Objects.equals(record, that.record);
    }

    @Override
    public int hashCode() {
        return Objects.hash(statistics, record);
    }
}
