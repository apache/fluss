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

package org.apache.fluss.row.encode;

import org.apache.fluss.annotation.Internal;

/** Persisted key and WAL layout of a KV table. */
@Internal
public enum KvKeyLayout {
    PLAIN,
    NAMESPACED;

    public byte[] encode(KvNamespace namespace, byte[] key) {
        if (this == PLAIN) {
            if (namespace != KvNamespace.DATA) {
                throw new IllegalArgumentException("PLAIN layout only supports DATA");
            }
            return key;
        }
        byte[] encoded = new byte[key.length + 1];
        encoded[0] = namespace.id();
        System.arraycopy(key, 0, encoded, 1, key.length);
        return encoded;
    }
}
