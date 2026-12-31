# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import time

import lance
import pyarrow as pa


for attempt in range(30):
    try:
        dataset = lance.dataset(
            "s3://fluss/lance/fluss/embedding_events.lance",
            storage_options={
                "aws_access_key_id": "rustfsadmin",
                "aws_secret_access_key": "rustfsadmin",
                "aws_endpoint": "http://127.0.0.1:%s" % os.environ.get("RUSTFS_API_PORT", "9000"),
                "allow_http": "true",
            },
        )
        table = dataset.to_table()
        if table.num_rows != 3:
            raise AssertionError("Expected 3 rows, got %s" % table.num_rows)
        break
    except Exception:
        if attempt == 29:
            raise
        time.sleep(2)

table = table.sort_by("event_id")
if table.column("event_id").to_pylist() != [1001, 1002, 1003]:
    raise AssertionError("Unexpected event IDs")
if table.column("item_id").to_pylist() != [101, 102, 101]:
    raise AssertionError("Unexpected item IDs")
expected = pa.array(
    [[0.12, 0.34, 0.56], [0.21, 0.43, 0.65], [0.14, 0.36, 0.58]],
    type=pa.list_(pa.float32()),
)
embeddings = table.column("embedding").combine_chunks()
if not embeddings.equals(expected):
    raise AssertionError("Unexpected embeddings: %s" % embeddings)
print(table)
