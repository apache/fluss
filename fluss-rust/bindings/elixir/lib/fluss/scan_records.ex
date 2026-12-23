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

defmodule Fluss.ScanRecords do
  @moduledoc """
  The result of one `Fluss.LogScanner.poll/2`, by bucket.

    * `records` - each bucket's records, in offset order; `[]` if read with no rows. No order
      across buckets.
    * `next_offsets` - per bucket this poll read, the offset to pass to `subscribe` to continue.
      Can be past the last record's offset (skipped batches). Other subscribed buckets are
      absent, so merge it into your saved offsets rather than replace them.

  Each record is a map with `:offset`, `:timestamp`, `:change_type` and `:row` (keyed by
  column name atoms).

  All records in one list:

      Enum.flat_map(scan_records.records, fn {_bucket, records} -> records end)
  """

  @enforce_keys [:records, :next_offsets]
  defstruct [:records, :next_offsets]

  @type scan_record :: %{
          offset: integer(),
          timestamp: integer(),
          change_type: :append_only | :insert | :update_before | :update_after | :delete,
          row: %{atom() => term()}
        }

  @type t :: %__MODULE__{
          records: %{Fluss.TableBucket.t() => [scan_record()]},
          next_offsets: %{Fluss.TableBucket.t() => integer()}
        }
end
