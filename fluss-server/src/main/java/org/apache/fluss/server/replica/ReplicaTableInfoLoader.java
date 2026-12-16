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

package org.apache.fluss.server.replica;

import org.apache.fluss.metadata.IndexTableInfo;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.TabletManagerBase;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.data.IndexRegistration;
import org.apache.fluss.utils.types.Tuple2;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.utils.Preconditions.checkState;

/** Loads replica metadata. Each instance caches reads for one creation or activation batch. */
final class ReplicaTableInfoLoader {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicaTableInfoLoader.class);

    private final ZooKeeperClient client;
    private final Map<TablePath, TableInfo> mainTables = new HashMap<>();
    private final Map<Tuple2<Long, Integer>, Map<String, IndexTableInfo>> indexesBySchema =
            new HashMap<>();

    ReplicaTableInfoLoader(ZooKeeperClient client) {
        this.client = client;
    }

    /** Revalidates metadata after snapshot download without using the batch caches. */
    static TableInfo loadRecoveryTableInfo(
            ZooKeeperClient client, TablePath path, TableBucket bucket, TableInfo expected)
            throws Exception {
        TableInfo owner = TabletManagerBase.getTableInfo(client, path);
        if (owner.getTableId() == bucket.getTableId()) {
            return owner;
        }
        checkState(expected.isIndexTable(), "Stale table for %s", bucket);
        IndexTableInfo index = (IndexTableInfo) expected;
        String name = index.getIndexName();
        checkState(owner.getTableId() == index.getMainTableId(), "Stale owner for %s", bucket);
        IndexTableInfo current =
                client.getIndexRegistration(path, name)
                        .flatMap(registration -> registration.toIndexTableInfo(owner, name))
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Missing or stale registration for "
                                                        + name
                                                        + " of "
                                                        + path));
        checkState(
                current.getTableId() == bucket.getTableId()
                        && current.getSchema().equals(index.getSchema()),
                "Stale index %s for %s",
                name,
                bucket);
        return current;
    }

    TableInfo loadPhysicalTable(TablePath path, long id) throws Exception {
        TableInfo owner = mainTables.get(path);
        if (owner == null) {
            owner = TabletManagerBase.getTableInfo(client, path);
            mainTables.put(path, owner);
        }
        if (owner.getTableId() == id) {
            return owner;
        }
        for (IndexTableInfo index : getOrLoadIndexes(owner).values()) {
            if (index.getTableId() == id) {
                return index;
            }
        }
        throw new IllegalStateException("Cannot resolve physical table " + id + " for " + path);
    }

    /** Returns the successfully resolved subset of the indexes declared by the owner. */
    Map<String, IndexTableInfo> getOrLoadIndexes(TableInfo owner) {
        // Share a failed read only within this batch to avoid retrying once per bucket.
        return indexesBySchema.computeIfAbsent(
                Tuple2.of(owner.getTableId(), owner.getSchemaId()), key -> loadIndexes(owner));
    }

    private Map<String, IndexTableInfo> loadIndexes(TableInfo owner) {
        TablePath path = owner.getTablePath();
        Map<String, IndexRegistration> registrations;
        try {
            registrations = client.getIndexRegistrations(path, owner.getSchema());
        } catch (Exception e) {
            LOG.error(
                    "Failed to read index registrations for {} (table {}, schema {})",
                    path,
                    owner.getTableId(),
                    owner.getSchemaId(),
                    e);
            return Collections.emptyMap();
        }

        Map<String, IndexTableInfo> loaded = new HashMap<>();
        for (Schema.Index index : owner.getSchema().getIndexes()) {
            String name = index.getIndexName();
            IndexRegistration registration = registrations.get(name);
            try {
                Optional<IndexTableInfo> info =
                        registration == null
                                ? Optional.empty()
                                : registration.toIndexTableInfo(owner, name);
                if (info.isPresent()) {
                    loaded.put(name, info.get());
                } else {
                    LOG.warn(
                            "Invalid registration for index {} of {} (expected table {}, registered table {}, schema {})",
                            name,
                            path,
                            owner.getTableId(),
                            registration == null ? "missing" : registration.getMainTableId(),
                            owner.getSchemaId());
                }
            } catch (RuntimeException e) {
                LOG.error(
                        "Failed to resolve index {} of {} (table {}, schema {})",
                        name,
                        path,
                        owner.getTableId(),
                        owner.getSchemaId(),
                        e);
            }
        }
        return loaded;
    }
}
