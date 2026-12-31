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

import org.apache.flink.api.common.typeutils.CompositeTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.MapSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;

import java.io.IOException;
import java.util.Map;

/** Serializer for {@link DataStatistics}. */
@Internal
public class DataStatisticsSerializer<K> extends TypeSerializer<DataStatistics<K>> {
    private final MapSerializer<K, Long> mapSerializer;

    /** Creates a serializer for the configured shuffle key type. */
    public DataStatisticsSerializer(TypeSerializer<K> keySerializer) {
        this.mapSerializer = new MapSerializer<>(keySerializer, LongSerializer.INSTANCE);
    }

    @Override
    public boolean isImmutableType() {
        return false;
    }

    @Override
    public TypeSerializer<DataStatistics<K>> duplicate() {
        return new DataStatisticsSerializer<>(mapSerializer.getKeySerializer().duplicate());
    }

    @Override
    public DataStatistics<K> createInstance() {
        return new DataStatistics<>();
    }

    @Override
    public DataStatistics<K> copy(DataStatistics<K> from) {
        return new DataStatistics<>(mapSerializer.copy(from.result()));
    }

    @Override
    public DataStatistics<K> copy(DataStatistics<K> from, DataStatistics<K> reuse) {
        // no benefit of reuse
        return copy(from);
    }

    @Override
    public int getLength() {
        return -1;
    }

    @Override
    public void serialize(DataStatistics<K> record, DataOutputView target) throws IOException {
        mapSerializer.serialize(record.result(), target);
    }

    @Override
    public DataStatistics<K> deserialize(DataInputView source) throws IOException {
        Map<K, Long> keyWeights = mapSerializer.deserialize(source);
        return new DataStatistics<>(keyWeights);
    }

    @Override
    public DataStatistics<K> deserialize(DataStatistics<K> reuse, DataInputView source)
            throws IOException {
        // not much benefit to reuse
        return deserialize(source);
    }

    @Override
    public void copy(DataInputView source, DataOutputView target) throws IOException {
        mapSerializer.copy(source, target);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof DataStatisticsSerializer
                && mapSerializer.equals(((DataStatisticsSerializer<?>) obj).mapSerializer);
    }

    @Override
    public int hashCode() {
        return mapSerializer.hashCode();
    }

    @Override
    public TypeSerializerSnapshot<DataStatistics<K>> snapshotConfiguration() {
        return new DataStatisticsSerializerSnapshot<>(this);
    }

    /** Snapshot class for the {@link DataStatisticsSerializer}. */
    public static class DataStatisticsSerializerSnapshot<K>
            extends CompositeTypeSerializerSnapshot<
                    DataStatistics<K>, DataStatisticsSerializer<K>> {
        private static final int CURRENT_VERSION = 1;

        /** Constructor for read instantiation. */
        @SuppressWarnings({"unused", "checkstyle:RedundantModifier"})
        public DataStatisticsSerializerSnapshot() {}

        @SuppressWarnings("checkstyle:RedundantModifier")
        public DataStatisticsSerializerSnapshot(DataStatisticsSerializer<K> serializer) {
            super(serializer);
        }

        @Override
        protected int getCurrentOuterSnapshotVersion() {
            return CURRENT_VERSION;
        }

        @Override
        protected TypeSerializer<?>[] getNestedSerializers(
                DataStatisticsSerializer<K> outerSerializer) {
            // Preserve the original snapshot layout for PARTITION_DYNAMIC.
            TypeSerializer<K> keySerializer = outerSerializer.mapSerializer.getKeySerializer();
            if (keySerializer.equals(StringSerializer.INSTANCE)) {
                return new TypeSerializer<?>[0];
            }
            return new TypeSerializer<?>[] {keySerializer};
        }

        @Override
        @SuppressWarnings("unchecked")
        protected DataStatisticsSerializer<K> createOuterSerializerWithNestedSerializers(
                TypeSerializer<?>[] nestedSerializers) {
            return new DataStatisticsSerializer<>(
                    (TypeSerializer<K>)
                            (nestedSerializers.length == 0
                                    ? StringSerializer.INSTANCE
                                    : nestedSerializers[0]));
        }
    }
}
