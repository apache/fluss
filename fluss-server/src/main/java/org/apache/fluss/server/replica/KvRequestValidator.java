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

import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.rpc.messages.PbPrefixLookupKey;
import org.apache.fluss.rpc.protocol.ApiKeys;

import java.util.Optional;

import static org.apache.fluss.config.ConfigOptions.KV_FORMAT_VERSION_2;

/** Checks client support for the key encoding used by a KV request. */
final class KvRequestValidator {
    private KvRequestValidator() {}

    /** Validates whether a client API version can access this primary-key table. */
    static void validateClientVersionForPkTable(
            ApiKeys apiKey, int apiVersion, TableInfo tableInfo) {
        if (tableInfo.getTableConfig().isOrderedKeyEnabled()) {
            int minimum =
                    apiKey == ApiKeys.PUT_KV
                            ? ApiKeys.ORDERED_KEYS_PUT_KV_MIN_VERSION
                            : apiKey == ApiKeys.PREFIX_LOOKUP
                                    ? ApiKeys.ORDERED_KEYS_PREFIX_LOOKUP_MIN_VERSION
                                    : ApiKeys.ORDERED_KEYS_LOOKUP_MIN_VERSION;
            if (apiVersion < minimum) {
                throw new UnsupportedVersionException(
                        "Ordered keys require " + apiKey + " version " + minimum + " or newer.");
            }
        }
        validateKvFormatVersion(apiVersion, tableInfo);
    }

    static void validateKvFormatVersion(int apiVersion, TableInfo tableInfo) {
        if (apiVersion >= 1) {
            return;
        }

        TableConfig tableConfig = tableInfo.getTableConfig();
        Optional<Integer> kvFormatVersion = tableConfig.getKvFormatVersion();
        if (tableConfig.getDataLakeFormat().isPresent()
                && kvFormatVersion.isPresent()
                && kvFormatVersion.get() == KV_FORMAT_VERSION_2
                && !tableInfo.isDefaultBucketKey()) {
            throw new UnsupportedVersionException(
                    String.format(
                            "Client API version %d is not supported for table '%s'. "
                                    + "This table uses new key encoding strategy (kv format version %d). "
                                    + "Please upgrade your Fluss client to a newer version.",
                            apiVersion, tableInfo.getTablePath(), kvFormatVersion.get()));
        }
    }

    static void validatePrefix(PbPrefixLookupKey key, TableInfo tableInfo) {
        if ((key.hasStartKey() || key.hasEndKey() || key.hasReverse())
                && !tableInfo.getTableConfig().isOrderedKeyEnabled()) {
            throw new UnsupportedVersionException(
                    "Ordered or bounded prefix lookups require ordered keys.");
        }
    }
}
