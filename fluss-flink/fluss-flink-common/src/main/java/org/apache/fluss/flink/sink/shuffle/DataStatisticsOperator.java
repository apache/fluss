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
import org.apache.fluss.annotation.VisibleForTesting;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.flink.row.RowWithOp;
import org.apache.fluss.flink.sink.serializer.FlussSerializationSchema;
import org.apache.fluss.flink.sink.serializer.SerializerInitContextImpl;
import org.apache.fluss.types.RowType;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.operators.coordination.OperatorEvent;
import org.apache.flink.runtime.operators.coordination.OperatorEventGateway;
import org.apache.flink.runtime.operators.coordination.OperatorEventHandler;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorParameters;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import static org.apache.fluss.flink.adapter.RuntimeContextAdapter.getIndexOfThisSubtask;
import static org.apache.fluss.utils.Preconditions.checkArgument;

/**
 * Reports local key weights at each checkpoint and forwards global weights to the partitioner.
 *
 * @param <InputT> input record type
 * @param <K> shuffle key type
 */
@Internal
public class DataStatisticsOperator<InputT, K>
        extends AbstractStreamOperator<StatisticsOrRecord<InputT, K>>
        implements OneInputStreamOperator<InputT, StatisticsOrRecord<InputT, K>>,
                OperatorEventHandler {

    private static final long serialVersionUID = 1L;

    private final String operatorName;
    private final RowType rowType;
    private final ShuffleKeyExtractor<K> keyExtractor;
    private final FlussSerializationSchema<InputT> flussSerializationSchema;
    private final OperatorEventGateway operatorEventGateway;

    private transient int subtaskIndex;
    private transient volatile DataStatistics<K> localStatistics;
    private transient TypeSerializer<DataStatistics<K>> statisticsSerializer;

    DataStatisticsOperator(
            StreamOperatorParameters<StatisticsOrRecord<InputT, K>> parameters,
            String operatorName,
            RowType rowType,
            ShuffleKeyExtractor<K> keyExtractor,
            OperatorEventGateway operatorEventGateway,
            FlussSerializationSchema<InputT> flussSerializationSchema) {
        super();
        checkArgument(keyExtractor != null, "Shuffle key extractor cannot be null.");
        this.operatorName = operatorName;
        this.operatorEventGateway = operatorEventGateway;
        this.flussSerializationSchema = flussSerializationSchema;
        this.rowType = rowType;
        this.keyExtractor = keyExtractor;
        this.setup(
                parameters.getContainingTask(),
                parameters.getStreamConfig(),
                parameters.getOutput());
    }

    @Override
    public void open() throws Exception {
        this.statisticsSerializer = new DataStatisticsSerializer<>(keyExtractor.createSerializer());
        try {
            // enable statistics collection for the serialization schema
            this.flussSerializationSchema.open(new SerializerInitContextImpl(rowType, true));
        } catch (Exception e) {
            throw new FlussRuntimeException(e);
        }
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        this.subtaskIndex = getIndexOfThisSubtask(getRuntimeContext());
        this.localStatistics = StatisticsUtil.createDataStatistics();
    }

    @Override
    public void handleOperatorEvent(OperatorEvent event) {
        checkArgument(
                event instanceof StatisticsEvent,
                String.format(
                        "Operator %s subtask %s received unexpected operator event %s",
                        operatorName, subtaskIndex, event.getClass()));
        StatisticsEvent statisticsEvent = (StatisticsEvent) event;
        LOG.debug(
                "Operator {} subtask {} received global data event from coordinator checkpoint {}",
                operatorName,
                subtaskIndex,
                statisticsEvent.getCheckpointId());
        DataStatistics<K> globalStatistics =
                StatisticsUtil.deserializeDataStatistics(
                        statisticsEvent.getStatisticsBytes(), statisticsSerializer);
        output.collect(new StreamRecord<>(StatisticsOrRecord.fromStatistics(globalStatistics)));
    }

    @Override
    public void processElement(StreamRecord<InputT> streamRecord) throws Exception {
        InputT record = streamRecord.getValue();
        RowWithOp rowWithOp = flussSerializationSchema.serialize(record);
        localStatistics.add(
                keyExtractor.getKey(rowWithOp.getRow()), StatisticsUtil.recordWeight(rowWithOp));
        output.collect(new StreamRecord<>(StatisticsOrRecord.fromRecord(record)));
    }

    @Override
    public void snapshotState(StateSnapshotContext context) {
        long checkpointId = context.getCheckpointId();
        LOG.debug(
                "Operator {} Subtask {} sending local statistics to coordinator for checkpoint {}",
                operatorName,
                subtaskIndex,
                checkpointId);
        operatorEventGateway.sendEventToCoordinator(
                StatisticsEvent.createStatisticsEvent(
                        checkpointId, localStatistics, statisticsSerializer));

        // Recreate the local statistics
        localStatistics = StatisticsUtil.createDataStatistics();
    }

    @VisibleForTesting
    public DataStatistics<K> getLocalStatistics() {
        return localStatistics;
    }
}
