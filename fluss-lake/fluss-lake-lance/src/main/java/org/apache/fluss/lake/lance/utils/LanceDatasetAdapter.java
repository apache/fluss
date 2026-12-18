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

package org.apache.fluss.lake.lance.utils;

import org.apache.fluss.lake.lance.LanceConfig;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.Dataset;
import org.lance.FragmentMetadata;
import org.lance.SourcedTransaction;
import org.lance.WriteParams;
import org.lance.operation.Append;
import org.lance.operation.UpdateConfig;

import java.util.List;
import java.util.Map;

/** Lance dataset API adapter. */
public class LanceDatasetAdapter {
    private static final BufferAllocator allocator = new RootAllocator();

    public static void createDataset(String datasetUri, Schema schema, WriteParams params) {
        Dataset.create(allocator, datasetUri, schema, params).close();
    }

    /** Opens the configured dataset. The caller owns the returned handle. */
    public static Dataset openDataset(LanceConfig config) {
        return Dataset.open()
                .allocator(allocator)
                .uri(config.getDatasetUri())
                .readOptions(LanceConfig.genReadOptionFromConfig(config))
                .build();
    }

    public static long commitAppend(
            LanceConfig config, List<FragmentMetadata> fragments, Map<String, String> properties) {
        // Lance rejects an empty Append; a no-op UpdateConfig still commits the tiering progress.
        try (Dataset dataset = openDataset(config);
                SourcedTransaction transaction =
                        dataset.newTransactionBuilder()
                                .operation(
                                        fragments.isEmpty()
                                                ? UpdateConfig.builder().build()
                                                : Append.builder().fragments(fragments).build())
                                .transactionProperties(properties)
                                .build();
                Dataset committedDataset = transaction.commit()) {
            return committedDataset.version();
        }
    }
}
