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

package org.apache.fluss.client.table.scanner.deletionvectors;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/** Test utilities for deletion vectors. */
class DeletionVectorTestUtils {

    private DeletionVectorTestUtils() {}

    /** Returns a serialized bitmap of the values. */
    static byte[] bitmap(long... values) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Roaring64Bitmap.bitmapOf(values).serialize(new DataOutputStream(out));
        return out.toByteArray();
    }
}
