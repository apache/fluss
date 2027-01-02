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

package org.apache.fluss.flink.procedure;

import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TablePath;

import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.ProcedureHint;
import org.apache.flink.table.procedure.ProcedureContext;

import java.util.Collections;

/**
 * Drops a secondary index from a Fluss table.
 *
 * <p>Usage example:
 *
 * <pre>
 * CALL sys.drop_index('my_db.my_table', 'idx_user');
 * </pre>
 */
public class DropIndexProcedure extends ProcedureBase {

    /**
     * Drops the named index, failing if the table or index does not exist.
     *
     * @param context the Flink procedure context
     * @param table the table name, optionally qualified by its database
     * @param indexName the secondary index name
     * @return a single success row after the table alteration completes
     * @throws Exception if the index cannot be dropped
     */
    @ProcedureHint(
            argument = {
                @ArgumentHint(name = "table", type = @DataTypeHint("STRING")),
                @ArgumentHint(name = "index_name", type = @DataTypeHint("STRING"))
            })
    public String[] call(ProcedureContext context, String table, String indexName)
            throws Exception {
        TablePath tablePath = parseTablePath(table, flussProcedureContext.getDefaultDatabase());
        TableChange.DropIndex dropIndex = TableChange.dropIndex(indexName);
        admin.alterTable(tablePath, Collections.singletonList(dropIndex), false).get();
        return new String[] {"success"};
    }
}
