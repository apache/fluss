/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.metadata.kafka.partition;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.KafkaValueConversionType;
import org.apache.fluss.exception.InvalidTableException;
import org.apache.fluss.types.DataType;

import javax.annotation.Nullable;

import java.time.ZoneId;
import java.util.List;
import java.util.function.Function;

/** Service-provider interface for Kafka partition mapping functions. */
@Internal
public interface KafkaPartitionFunction {

    /** Returns the identifier used in a mapping expression. */
    String name();

    /**
     * Validates argument types and literals during table resolution. The returned call captures
     * validated constants and can compile thread-safe evaluators without inspecting a record.
     */
    BoundCall bind(
            List<KafkaPartitionExpression> args,
            KafkaValueConversionType valueType,
            ZoneId defaultZone);

    /**
     * Static scalar types exposed to function providers. Character values are Java strings, binary
     * values are byte arrays, and other columns use their Fluss internal representation. Any
     * nullable source or function may return Java null.
     */
    enum Type {
        NULL,
        CHAR,
        STRING,
        BOOLEAN,
        BINARY,
        BYTES,
        DECIMAL,
        TINYINT,
        SMALLINT,
        INT,
        BIGINT,
        FLOAT,
        DOUBLE,
        DATE,
        TIME_WITHOUT_TIME_ZONE,
        TIMESTAMP_WITHOUT_TIME_ZONE,
        TIMESTAMP_WITH_LOCAL_TIME_ZONE;

        static Type forColumn(DataType type) {
            switch (type.getTypeRoot()) {
                case INTEGER:
                    return INT;
                case ARRAY:
                case MAP:
                case ROW:
                case VARIANT:
                    throw new InvalidTableException(
                            "Unsupported Kafka partition source type " + type + ".");
                default:
                    return valueOf(type.getTypeRoot().name());
            }
        }
    }

    /** Evaluates one expression against the current record. */
    @FunctionalInterface
    interface Evaluator {
        /** Returns the expression's scalar value, or null. */
        @Nullable
        Object eval(KafkaRecordEvalContext record);
    }

    /** A statically typed call with a compiler for its already-bound arguments. */
    final class BoundCall {
        final Type type;
        private final Function<List<Evaluator>, Evaluator> compiler;

        /** Creates a call with an inferred result type and a write-plan compiler. */
        public BoundCall(Type type, Function<List<Evaluator>, Evaluator> compiler) {
            this.type = type;
            this.compiler = compiler;
        }

        Evaluator compile(List<Evaluator> args) {
            return compiler.apply(args);
        }
    }
}
