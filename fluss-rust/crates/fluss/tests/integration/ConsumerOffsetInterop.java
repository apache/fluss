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
import org.apache.fluss.client.admin.OffsetMetadata;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TablePath;

import java.time.Duration;
import java.util.Collections;

class ConsumerOffsetInterop {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.setString(ConfigOptions.BOOTSTRAP_SERVERS.key(), args[1]);
        conf.setString(ConfigOptions.CLIENT_CONSUMER_GROUP_ID.key(), args[4]);
        conf.setBoolean(ConfigOptions.CLIENT_CONSUMER_AUTO_COMMIT_ENABLED.key(), false);
        long partition = Long.parseLong(args[5]);
        try (Connection conn = ConnectionFactory.createConnection(conf);
                Table table = conn.getTable(TablePath.of(args[2], args[3]));
                LogScanner scanner = table.newScan().createLogScanner()) {
            TableBucket bucket = new TableBucket(table.getTableInfo().getTableId(), partition, 0);
            if ("commit".equals(args[0])) {
                scanner.subscribeFromBeginning(partition, 0);
                scanner.commitSync(Collections.singletonMap(bucket, new OffsetMetadata(3, "java")));
                return;
            }
            OffsetMetadata saved =
                    conn.getAdmin().listConsumerGroupOffsets(args[4], Collections.singleton(bucket))
                            .get().get(bucket);
            if (saved.getOffset() != 5 || !"rust".equals(saved.getMetadata())) {
                throw new AssertionError("unexpected Rust checkpoint: " + saved);
            }
            scanner.subscribeFromCommittedOffset(partition, 0);
            long start = System.nanoTime();
            while (System.nanoTime() - start < Duration.ofSeconds(20).toNanos()) {
                for (ScanRecord record : scanner.poll(Duration.ofSeconds(1))) {
                    if (record.logOffset() != 5) {
                        throw new AssertionError("resumed at " + record.logOffset());
                    }
                    return;
                }
            }
            throw new AssertionError("no records after Rust checkpoint");
        }
    }
}
