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

package org.apache.fluss.lake.iceberg;

import org.apache.fluss.annotation.Internal;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

import static org.apache.fluss.utils.Preconditions.checkState;

/** Looks up the {@link IcebergVersionAdapter} of the Iceberg version this plugin is built with. */
@Internal
public final class IcebergVersionAdapters {

    private IcebergVersionAdapters() {}

    /**
     * Returns the registered adapter, or the adapter of the Iceberg version this module compiles
     * against if none is registered.
     */
    public static IcebergVersionAdapter get() {
        return Holder.ADAPTER;
    }

    private static IcebergVersionAdapter load() {
        // the plugin classloader, since the thread context classloader may not see the plugin
        ClassLoader classLoader = IcebergVersionAdapter.class.getClassLoader();
        List<IcebergVersionAdapter> adapters = new ArrayList<>();
        for (IcebergVersionAdapter adapter :
                ServiceLoader.load(IcebergVersionAdapter.class, classLoader)) {
            adapters.add(adapter);
        }
        checkState(
                adapters.size() <= 1,
                "Found more than one Iceberg version adapter: %s. "
                        + "Install only one Iceberg lake plugin.",
                adapters);
        return adapters.isEmpty() ? new Iceberg110Adapter() : adapters.get(0);
    }

    private static final class Holder {
        private static final IcebergVersionAdapter ADAPTER = load();
    }
}
