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

defmodule Fluss.Integration.ConsumerOffsetsTest do
  use Fluss.Test.IntegrationCase, async: false

  test "resume a single table at the explicitly committed offset", %{conn: conn, admin: admin} do
    suffix = System.unique_integer([:positive])
    name = "restore_#{suffix}"
    group = "elixir-#{suffix}"
    schema = Fluss.Schema.column(Fluss.Schema.new(), "id", :int)

    :ok =
      Fluss.Admin.create_table(
        admin,
        "fluss",
        name,
        Fluss.TableDescriptor.new!(schema, bucket_count: 1)
      )

    table = Fluss.Table.get!(conn, "fluss", name)
    writer = Fluss.AppendWriter.new!(table)
    for id <- [10, 20], do: assert({:ok, _} = Fluss.AppendWriter.append(writer, [id]))
    :ok = Fluss.AppendWriter.flush(writer)
    bucket = {Fluss.Admin.get_table_info!(admin, "fluss", name).table_id, nil, 0}
    {:ok, first} = Fluss.LogScanner.new(table, group_id: group)
    {:ok, result} = Fluss.LogScanner.commit_sync(first, [{bucket, {1, "checkpoint"}}])
    successful(result)
    {:ok, saved} = Fluss.Admin.get_consumer_offsets(admin, group, [bucket])
    assert saved[bucket] == {1, "checkpoint"}
    {:ok, next} = Fluss.LogScanner.new(table, group_id: group)
    :ok = Fluss.LogScanner.subscribe_from_committed(next, [bucket])
    assert [%{offset: 1, row: %{id: 20}}] = poll(next)
    :ok = Fluss.Admin.drop_table(admin, "fluss", name)
  end

  defp poll(scanner) do
    :ok = Fluss.LogScanner.poll(scanner, 10_000)

    receive do
      {:fluss_records, records} -> records
      {:fluss_poll_error, error} -> flunk(inspect(error))
    after
      15_000 -> flunk("poll did not complete")
    end
  end

  defp successful(result) do
    assert result.request.status == :success
    assert Enum.all?(result.buckets, fn {_, value} -> value.status == :success end)
  end
end
