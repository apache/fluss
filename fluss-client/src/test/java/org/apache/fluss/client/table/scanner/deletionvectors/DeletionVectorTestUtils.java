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

import org.apache.fluss.lake.source.LakeSplit;
import org.apache.fluss.lake.source.TestingLakeSplit;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** Test utilities for deletion vectors. */
class DeletionVectorTestUtils {

    private DeletionVectorTestUtils() {}

    /** Returns a serialized bitmap of the values. */
    static byte[] bitmap(long... values) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Roaring64Bitmap.bitmapOf(values).serialize(new DataOutputStream(out));
        return out.toByteArray();
    }

    /** Returns a lake split of a table without partitions that reads the data files. */
    static LakeSplit lakeSplit(int bucket, String... fileNames) {
        return lakeSplit(bucket, Collections.emptyList(), fileNames);
    }

    /** Returns a lake split that reads the data files. */
    static LakeSplit lakeSplit(int bucket, List<String> partition, String... fileNames) {
        return new TestingLakeSplit(bucket, partition) {
            @Override
            public List<String> fileNames() {
                return Arrays.asList(fileNames);
            }
        };
    }
}
