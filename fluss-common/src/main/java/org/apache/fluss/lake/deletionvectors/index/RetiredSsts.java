/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.deletionvectors.index;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.utils.json.JsonSerdeUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** A retirement record: the SSTs of a bucket's checkpoint that its later checkpoints don't use. */
@Internal
public final class RetiredSsts {

    private final TableBucket bucket;
    private final List<String> fileNames;

    /**
     * Creates a retirement record.
     *
     * @param fileNames the names of the SSTs in the shared directory of {@code bucket}
     */
    public RetiredSsts(TableBucket bucket, List<String> fileNames) {
        this.bucket = bucket;
        this.fileNames = Collections.unmodifiableList(new ArrayList<>(fileNames));
    }

    public TableBucket getBucket() {
        return bucket;
    }

    public List<String> getFileNames() {
        return fileNames;
    }

    byte[] toJsonBytes() {
        return JsonSerdeUtils.writeValueAsBytes(this, RetiredSstsJsonSerde.INSTANCE);
    }

    static RetiredSsts fromJsonBytes(byte[] bytes) {
        return JsonSerdeUtils.readValue(bytes, RetiredSstsJsonSerde.INSTANCE);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof RetiredSsts)) {
            return false;
        }
        RetiredSsts that = (RetiredSsts) o;
        return bucket.equals(that.bucket) && fileNames.equals(that.fileNames);
    }

    @Override
    public int hashCode() {
        return Objects.hash(bucket, fileNames);
    }

    @Override
    public String toString() {
        return "RetiredSsts{bucket=" + bucket + ", fileNames=" + fileNames + '}';
    }
}
