/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.variant.Variant;

import java.util.Collections;

class VariantInterop {
    public static void main(String[] args) throws Exception {
        Configuration config = new Configuration();
        config.setString(ConfigOptions.BOOTSTRAP_SERVERS.key(), args[0]);
        TablePath path = TablePath.of(args[1], args[2]);
        try (Connection conn = ConnectionFactory.createConnection(config);
                Admin admin = conn.getAdmin()) {
            admin.createTable(
                            path,
                            TableDescriptor.builder()
                                    .schema(Schema.newBuilder().column("id", DataTypes.INT()).build())
                                    .logFormat(LogFormat.valueOf(args[3]))
                                    .distributedBy(1)
                                    .build(),
                            false)
                    .get();
            try (Table table = conn.getTable(path)) {
                table.newAppend().createWriter().append(GenericRow.of(0)).get();
            }
            admin.alterTable(
                            path,
                            Collections.singletonList(
                                    TableChange.addColumn(
                                            "v", DataTypes.VARIANT(), null, TableChange.ColumnPosition.last())),
                            false)
                    .get();
        }
        config.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_ENABLED, true);
        config.set(ConfigOptions.CLIENT_WRITER_VARIANT_SHREDDING_MIN_SAMPLE_SIZE, 1);
        try (Connection conn = ConnectionFactory.createConnection(config);
                Table table = conn.getTable(path)) {
            AppendWriter writer = table.newAppend().createWriter();
            writer.append(GenericRow.of(1, Variant.fromJson("{\"x\":7}"))).get();
            writer.flush();
            writer.append(GenericRow.of(2, Variant.fromJson("{\"x\":22,\"a\":[10,null]}"))).get();
            writer.append(GenericRow.of(3, null)).get();
            writer.append(GenericRow.of(4, Variant.ofNull())).get();
            writer.append(GenericRow.of(5, Variant.fromJson("{\"x\":\"42\"}"))).get();
        }
    }
}
