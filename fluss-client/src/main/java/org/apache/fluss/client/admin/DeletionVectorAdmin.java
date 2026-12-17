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

package org.apache.fluss.client.admin;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.exception.RetriableException;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.rpc.messages.GetDeletionVectorsRequest;
import org.apache.fluss.rpc.messages.GetDeletionVectorsResponse;

import java.util.concurrent.CompletableFuture;

/**
 * Admin requests that Fluss's own jobs send for tables with deletion vectors. {@link FlussAdmin}
 * implements them, and jobs reach them through {@link #of(Admin)}. They take and return protocol
 * messages, so they are not part of {@link Admin}.
 */
@Internal
public interface DeletionVectorAdmin {

    /**
     * Sends a request for a bucket's deletion vectors to the leader of that bucket. Fails with a
     * {@link RetriableException} while the leader is unknown. A leader error also drops the cached
     * leader, so a retry looks it up again.
     *
     * @param tablePath the table path, used to find the leader
     * @param request the request, which names the table, partition and bucket
     * @return the leader's answer
     */
    CompletableFuture<GetDeletionVectorsResponse> getDeletionVectors(
            TablePath tablePath, GetDeletionVectorsRequest request);

    /**
     * Returns the deletion vector requests of {@code admin}, which must belong to a Fluss
     * connection.
     */
    static DeletionVectorAdmin of(Admin admin) {
        if (admin instanceof DeletionVectorAdmin) {
            return (DeletionVectorAdmin) admin;
        }
        throw new UnsupportedOperationException(
                String.format(
                        "%s sends no deletion vector requests; use the admin of a Fluss"
                                + " connection.",
                        admin.getClass().getName()));
    }
}
