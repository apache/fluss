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

package org.apache.fluss.server.utils;

import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.metadata.AggFunction;
import org.apache.fluss.metadata.AggFunctionType;
import org.apache.fluss.metadata.AggFunctions;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.rpc.messages.PbAddColumn;
import org.apache.fluss.rpc.messages.PbKeyValue;
import org.apache.fluss.types.DataType;
import org.apache.fluss.utils.json.DataTypeJsonSerde;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import java.util.HashMap;
import java.util.Map;

/** Conversions from server-side RPC table changes to metadata changes. */
final class ServerTableChangeUtils {

    private ServerTableChangeUtils() {}

    static TableChange.AddColumn toAddColumn(
            PbAddColumn pbAddColumn, TableChange.ColumnPosition position) {
        AggFunction aggFunction = toAggFunction(pbAddColumn);
        DataType dataType =
                JsonSerdeUtils.readValue(pbAddColumn.getDataTypeJson(), DataTypeJsonSerde.INSTANCE);
        String comment = pbAddColumn.hasComment() ? pbAddColumn.getComment() : null;
        if (pbAddColumn.getSequenceGroupSequenceColumnsCount() > 0) {
            return TableChange.addColumnToSequenceGroup(
                    pbAddColumn.getColumnName(),
                    dataType,
                    comment,
                    position,
                    aggFunction,
                    pbAddColumn.getSequenceGroupSequenceColumnsList());
        }
        return TableChange.addColumn(
                pbAddColumn.getColumnName(), dataType, comment, position, aggFunction);
    }

    private static AggFunction toAggFunction(PbAddColumn pbAddColumn) {
        if (!pbAddColumn.hasAggFunctionType()) {
            return null;
        }

        AggFunctionType type = AggFunctionType.fromString(pbAddColumn.getAggFunctionType());
        if (type == null) {
            throw new InvalidConfigException(
                    String.format(
                            "Unknown aggregation function type: %s",
                            pbAddColumn.getAggFunctionType()));
        }

        Map<String, String> parameters = new HashMap<>();
        for (PbKeyValue parameter : pbAddColumn.getAggFunctionParamsList()) {
            parameters.put(parameter.getKey(), parameter.getValue());
        }
        return AggFunctions.of(type, parameters);
    }
}
