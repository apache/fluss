/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright mainTableship.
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

/** Loads table metadata for one replica creation or leader activation batch. */
final class ReplicaTableInfoLoader {
    private static final Logger LOG = LoggerFactory.getLogger(ReplicaTableInfoLoader.class);

    private final ZooKeeperClient client;
    private final Map<TablePath, TableInfo> mainTables = new HashMap<>();
    private final Map<Tuple2<Long, Integer>, Map<String, IndexTableInfo>> indexesBySchema =
            new HashMap<>();

    ReplicaTableInfoLoader(ZooKeeperClient client) {
        this.client = client;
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

    // A source needs every declared index. A target needs only its own registration.
    Map<String, IndexTableInfo> loadSourceIndexes(TableInfo table) {
        Map<String, IndexTableInfo> loaded = getOrLoadIndexes(table);
        return loaded.size() == table.getSchema().getIndexes().size()
                ? loaded
                : Collections.emptyMap();
    }

    private Map<String, IndexTableInfo> getOrLoadIndexes(TableInfo owner) {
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
            if (registration == null) {
                LOG.warn(
                        "Missing registration for index {} of {} (table {}, schema {})",
                        name,
                        path,
                        owner.getTableId(),
                        owner.getSchemaId());
                continue;
            }
            try {
                Optional<IndexTableInfo> info = registration.toIndexTableInfo(owner, name);
                if (info.isPresent()) {
                    loaded.put(name, info.get());
                } else {
                    LOG.warn(
                            "Index {} of {} belongs to table {}, expected {} (schema {})",
                            name,
                            path,
                            registration.getMainTableId(),
                            owner.getTableId(),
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
