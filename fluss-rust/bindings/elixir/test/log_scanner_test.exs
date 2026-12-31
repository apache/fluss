# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

defmodule Fluss.LogScannerTest do
  use ExUnit.Case, async: true

  alias Fluss.LogScanner

  # Checked before the scanner is used, so any term works.
  @scanner :scanner

  test "raises ArgumentError on malformed arguments" do
    earliest = Fluss.earliest_offset()

    for {call, message} <- [
          {fn -> LogScanner.subscribe(@scanner, -1, 0) end, "expected the bucket"},
          {fn -> LogScanner.subscribe(@scanner, 0x80000000, 0) end, "expected the bucket"},
          {fn -> LogScanner.subscribe(@scanner, 0, 1.0) end, "expected the offset"},
          {fn -> LogScanner.subscribe(@scanner, 0, 2 ** 63) end, "expected the offset"},
          {fn -> LogScanner.subscribe_buckets(@scanner, [{0, 0}]) end,
           "expected a map %{bucket => offset}"},
          {fn -> LogScanner.subscribe_buckets(@scanner, %{0 => nil}) end, "expected the offset"},
          {fn -> LogScanner.subscribe_buckets(@scanner, %URI{}) end, "expected a map"},
          {fn ->
             bucket = %Fluss.TableBucket{table_id: 1, partition_id: nil, bucket_id: 0}
             LogScanner.subscribe_buckets(@scanner, %{0 => 1, bucket => 2})
           end, "expected each bucket once"},
          {fn -> LogScanner.subscribe_partition(@scanner, "1", 0, earliest) end,
           "expected the partition id"},
          {fn -> LogScanner.subscribe_partition_buckets(@scanner, %{0 => 0}) end,
           "expected a {partition_id, bucket} key"},
          {fn ->
             bucket = %Fluss.TableBucket{table_id: 1, partition_id: nil, bucket_id: 0}
             LogScanner.subscribe_partition_buckets(@scanner, %{bucket => 0})
           end, "expected the partition id"},
          {fn -> LogScanner.subscribe_partition_buckets(@scanner, %{{1, -1} => 0}) end,
           "expected the bucket"},
          {fn -> LogScanner.unsubscribe(@scanner, nil) end, "expected the bucket"},
          {fn -> LogScanner.unsubscribe_partition(@scanner, :p, 0) end,
           "expected the partition id"},
          {fn -> LogScanner.poll(@scanner, -1) end, "expected the timeout"}
        ] do
      assert_raise ArgumentError, ~r/#{Regex.escape(message)}/, call
    end
  end
end
