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

defmodule Fluss.Test.IntegrationCase do
  @moduledoc """
  Testing Template for Fluss integration tests
  """
  use ExUnit.CaseTemplate
  alias Fluss.Test.Cluster

  using do
    quote do
      @moduletag :integration
      alias Fluss.Test.Cluster
      import Fluss.Test.IntegrationCase, only: [poll_records: 2, poll_scan_records: 2]
    end
  end

  setup_all do
    case Cluster.ensure_started() do
      {:ok, servers} ->
        config = Fluss.Config.new(servers)
        {conn, admin} = Cluster.connect_with_retry(config, 90)
        %{conn: conn, admin: admin, config: config}

      {:error, reason} ->
        raise "Failed to start Fluss cluster: #{reason}"
    end
  end

  @doc "Polls until `expected_count` records or 10 s; returns them in one list."
  def poll_records(scanner, expected_count) do
    scanner
    |> poll_scan_records(expected_count)
    |> Enum.flat_map(fn scan_records -> Enum.flat_map(scan_records.records, &elem(&1, 1)) end)
  end

  @doc "Like `poll_records/2`, but returns each poll's `%Fluss.ScanRecords{}`."
  def poll_scan_records(scanner, expected_count) do
    deadline = System.monotonic_time(:millisecond) + 10_000
    do_poll(scanner, expected_count, deadline, [])
  end

  defp do_poll(_scanner, remaining_count, _deadline, acc) when remaining_count <= 0,
    do: Enum.reverse(acc)

  defp do_poll(scanner, remaining_count, deadline, acc) do
    remaining_ms = deadline - System.monotonic_time(:millisecond)

    if remaining_ms <= 0 do
      Enum.reverse(acc)
    else
      {:ok, ref} = Fluss.LogScanner.poll(scanner, min(5_000, remaining_ms))

      receive do
        {:fluss_records, ^ref, scan_records} ->
          count =
            Enum.reduce(scan_records.records, 0, fn {_, records}, n -> n + length(records) end)

          do_poll(scanner, remaining_count - count, deadline, [scan_records | acc])

        {:fluss_poll_error, ^ref, error} ->
          raise error
      end
    end
  end
end
