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

package org.apache.fluss.lake.iceberg.source;

import org.apache.fluss.lake.iceberg.IcebergVersionAdapters;
import org.apache.fluss.lake.serializer.SimpleVersionedSerializer;
import org.apache.fluss.utils.InstantiationUtils;

import org.apache.iceberg.IcebergBuild;

import java.io.IOException;

import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.fromJsonBytes;
import static org.apache.fluss.lake.iceberg.utils.IcebergJsonSerdeUtils.toJsonBytes;

/**
 * Serializer for {@link IcebergSplit}.
 *
 * <h3>Version Evolution:</h3>
 *
 * <ul>
 *   <li><b>Version 1:</b> Initial version. Java serialization of {@link IcebergSplit}, which can
 *       only be read by the Iceberg version that wrote it, so newer Iceberg versions reject it.
 *   <li><b>Version 2:</b> A JSON document written by {@link IcebergSplitJsonSerde}, so that the
 *       split can be read across Iceberg versions.
 *   <li><b>Version 3 (Current):</b> Stores a list of file scan tasks in {@code file_scan_tasks}
 *       instead of a single {@code file_scan_task}.
 * </ul>
 *
 * <p>This serializer can deserialize splits of all previous versions, but always produces the
 * current version during serialization.
 */
public class IcebergSplitSerializer implements SimpleVersionedSerializer<IcebergSplit> {

    private static final int VERSION_1 = 1;
    private static final int VERSION_2 = 2;
    private static final int VERSION_3 = 3;
    private static final int CURRENT_VERSION = VERSION_3;

    @Override
    public int getVersion() {
        return CURRENT_VERSION;
    }

    @Override
    public byte[] serialize(IcebergSplit icebergSplit) throws IOException {
        return toJsonBytes(icebergSplit, IcebergSplitJsonSerde.INSTANCE);
    }

    @Override
    public IcebergSplit deserialize(int version, byte[] serialized) throws IOException {
        switch (version) {
            case VERSION_1:
                return deserializeV1(serialized);
            case VERSION_2:
                return fromJsonBytes(
                        serialized, IcebergSplitJsonSerde.INSTANCE::deserializeV2, "IcebergSplit");
            case VERSION_3:
                return fromJsonBytes(serialized, IcebergSplitJsonSerde.INSTANCE, "IcebergSplit");
            default:
                throw new IOException(
                        String.format(
                                "Unsupported IcebergSplit serializer version %s, the supported versions are %s, %s and %s.",
                                version, VERSION_1, VERSION_2, VERSION_3));
        }
    }

    private IcebergSplit deserializeV1(byte[] serialized) throws IOException {
        if (!IcebergVersionAdapters.get().canReadJavaSerializedState()) {
            throw new IOException(
                    String.format(
                            "Cannot restore a lake split of serializer version 1 with Iceberg %s, "
                                    + "because it was written with Java serialization by an earlier Iceberg plugin. "
                                    + "Restore the job with the Iceberg 1.10 plugin (fluss-lake-iceberg) "
                                    + "of this Fluss version and take a savepoint, which writes version 2, "
                                    + "then switch to the Iceberg %s plugin.",
                            IcebergBuild.version(), IcebergBuild.version()));
        }
        try {
            return InstantiationUtils.deserializeObject(serialized, getClass().getClassLoader());
        } catch (ClassNotFoundException e) {
            throw new IOException(e);
        }
    }
}
