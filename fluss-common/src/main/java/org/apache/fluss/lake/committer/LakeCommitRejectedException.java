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

package org.apache.fluss.lake.committer;

import org.apache.fluss.annotation.PublicEvolving;

import java.io.IOException;

/**
 * A {@link LakeCommitter} knows the lake did not apply this commit. The caller may abort the
 * committable and plan a new round. A lost response alone does not establish rejection.
 *
 * @since 1.1
 */
@PublicEvolving
public class LakeCommitRejectedException extends IOException {

    private static final long serialVersionUID = 1L;

    /** Creates a rejection with the underlying failure. */
    public LakeCommitRejectedException(String message, Throwable cause) {
        super(message, cause);
    }
}
