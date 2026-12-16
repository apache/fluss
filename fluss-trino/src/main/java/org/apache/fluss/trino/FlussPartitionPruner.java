/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.trino;

import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.predicate.And;
import org.apache.fluss.predicate.Predicate;
import org.apache.fluss.predicate.PredicateBuilder;
import org.apache.fluss.types.DataTypeRoot;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.PartitionUtils;

import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.utils.Preconditions.checkArgument;
import static org.apache.fluss.utils.Preconditions.checkNotNull;

/** Converts partition-key domains into predicates for Admin partition discovery. */
final class FlussPartitionPruner {
    private FlussPartitionPruner() {}

    static Optional<Predicate> extractPartitionPredicate(
            TableInfo tableInfo, TupleDomain<FlussColumnHandle> constraint) {
        checkNotNull(tableInfo, "tableInfo is null");
        checkNotNull(constraint, "constraint is null");
        checkArgument(!constraint.isNone(), "constraint is none; skip split planning instead");
        if (!tableInfo.isPartitioned() || constraint.isAll()) {
            return Optional.empty();
        }

        RowType partitionType = PartitionUtils.partitionRowType(tableInfo);
        PredicateBuilder builder = new PredicateBuilder(partitionType);
        Map<FlussColumnHandle, Domain> domains = constraint.getDomains().get();
        List<Predicate> conjuncts = new ArrayList<>();
        for (int i = 0; i < partitionType.getFieldCount(); i++) {
            String name = partitionType.getFields().get(i).getName();
            int ordinal = tableInfo.getRowType().getFieldIndex(name);
            Domain domain = domains.get(new FlussColumnHandle(name, ordinal));
            if (domain == null || domain.isNullAllowed()) {
                continue;
            }
            DataTypeRoot root = partitionType.getTypeAt(i).getTypeRoot();
            // Binary partition-name conversion is not enabled by this connector yet.
            if (root != DataTypeRoot.BYTES) {
                FlussDomainPredicateConverter.convert(builder, i, root, domain)
                        .ifPresent(conjuncts::add);
            }
        }
        return conjuncts.isEmpty()
                ? Optional.empty()
                : Optional.of(FlussDomainPredicateConverter.combine(And.INSTANCE, conjuncts));
    }
}
