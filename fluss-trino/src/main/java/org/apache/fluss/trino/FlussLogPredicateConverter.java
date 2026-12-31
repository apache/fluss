/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.fluss.trino;

import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.predicate.And;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;

import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Converts Trino domains into conservative Arrow batch statistics predicates. */
final class FlussLogPredicateConverter {
    private FlussLogPredicateConverter() {}

    static Optional<Predicate> convert(
            TableInfo table, TupleDomain<FlussColumnHandle> constraint, int threshold) {
        if (constraint.isAll() || constraint.isNone()) {
            return Optional.empty();
        }
        RowType rowType = table.getRowType();
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Map<FlussColumnHandle, Domain> domains = constraint.getDomains().get();
        List<Predicate> conjuncts = new ArrayList<>();
        for (int index : table.getStatsIndexMapping()) {
            Domain domain =
                    domains.get(
                            new FlussColumnHandle(rowType.getFields().get(index).getName(), index));
            if (domain == null || domain.isNullAllowed()) {
                continue;
            }
            DataTypeRoot root = rowType.getTypeAt(index).getTypeRoot();
            // The core BYTES comparator uses signed bytes, unlike Trino VARBINARY.
            if (root != DataTypeRoot.BYTES) {
                FlussDomainPredicateConverter.convert(
                                builder, index, root, domain.simplify(threshold))
                        .ifPresent(conjuncts::add);
            }
        }
        return conjuncts.isEmpty()
                ? Optional.empty()
                : Optional.of(FlussDomainPredicateConverter.combine(And.INSTANCE, conjuncts));
    }
}
