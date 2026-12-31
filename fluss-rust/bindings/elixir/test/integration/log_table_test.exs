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

defmodule Fluss.Integration.LogTableTest do
  use Fluss.Test.IntegrationCase, async: false

  @database "fluss"

  describe "append and scan" do
    test "append rows and scan with log scanner", %{conn: conn, admin: admin} do
      table_name = "ex_test_append_and_scan_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("c1", :int)
        |> Fluss.Schema.column("c2", :string)

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      # Append 6 rows
      for {c1, c2} <- [{1, "a1"}, {2, "a2"}, {3, "a3"}, {4, "a4"}, {5, "a5"}, {6, "a6"}] do
        {:ok, _} = Fluss.AppendWriter.append(writer, [c1, c2])
      end

      :ok = Fluss.AppendWriter.flush(writer)

      # Scan all records
      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      records = poll_records(scanner, 6)

      assert length(records) == 6

      sorted = Enum.sort_by(records, fn r -> r[:row][:c1] end)

      for {record, i} <- Enum.with_index(sorted, 1) do
        assert record[:row][:c1] == i
        assert record[:row][:c2] == "a#{i}"
        assert record[:change_type] == :append_only
      end

      # Unsubscribe should not error
      :ok = Fluss.LogScanner.unsubscribe(scanner, 0)

      cleanup_table(admin, table_name)
    end

    test "append with nil values", %{conn: conn, admin: admin} do
      table_name = "ex_test_append_nil_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("name", :string)

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      {:ok, _} = Fluss.AppendWriter.append(writer, [1, nil])
      {:ok, _} = Fluss.AppendWriter.append(writer, [2, "present"])
      :ok = Fluss.AppendWriter.flush(writer)

      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      records = poll_records(scanner, 2)
      assert length(records) == 2

      sorted = Enum.sort_by(records, fn r -> r[:row][:id] end)
      assert Enum.at(sorted, 0)[:row][:name] == nil
      assert Enum.at(sorted, 1)[:row][:name] == "present"

      cleanup_table(admin, table_name)
    end
  end

  describe "multiple data types" do
    test "tinyint, smallint, int, bigint, float, double, string, boolean", %{
      conn: conn,
      admin: admin
    } do
      table_name = "ex_test_data_types_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("a_tinyint", :tinyint)
        |> Fluss.Schema.column("b_smallint", :smallint)
        |> Fluss.Schema.column("c_int", :int)
        |> Fluss.Schema.column("d_bigint", :bigint)
        |> Fluss.Schema.column("e_float", :float)
        |> Fluss.Schema.column("f_double", :double)
        |> Fluss.Schema.column("g_string", :string)
        |> Fluss.Schema.column("h_bool", :boolean)

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      {:ok, _} =
        Fluss.AppendWriter.append(writer, [
          127,
          32_000,
          42,
          1_000_000_000_000,
          3.14,
          2.718281828,
          "hello",
          true
        ])

      {:ok, _} =
        Fluss.AppendWriter.append(writer, [-128, -32_000, -1, -999, 0.0, -1.5, "", false])

      :ok = Fluss.AppendWriter.flush(writer)

      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      records = poll_records(scanner, 2)
      assert length(records) == 2

      sorted = Enum.sort_by(records, fn r -> r[:row][:c_int] end)
      row1 = Enum.at(sorted, 0)[:row]
      row2 = Enum.at(sorted, 1)[:row]

      assert row1[:a_tinyint] == -128
      assert row1[:b_smallint] == -32_000
      assert row1[:c_int] == -1
      assert row1[:d_bigint] == -999
      assert row1[:g_string] == ""
      assert row1[:h_bool] == false

      assert row2[:a_tinyint] == 127
      assert row2[:b_smallint] == 32_000
      assert row2[:c_int] == 42
      assert row2[:d_bigint] == 1_000_000_000_000
      assert row2[:g_string] == "hello"
      assert row2[:h_bool] == true

      cleanup_table(admin, table_name)
    end

    test "round-trips array, map, and row values", %{conn: conn, admin: admin} do
      table_name = "ex_test_complex_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("tags", {:array, :string})
        |> Fluss.Schema.column("attrs", {:map, :string, :int})
        |> Fluss.Schema.column("point", {:row, [{"x", :int}, {"y", :int}]})

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      # A MAP<string,int> takes string keys (data); a ROW takes atom keys
      # (field names — the write side resolves them via Atom.from_str/2).
      {:ok, _} =
        Fluss.AppendWriter.append(writer, [
          1,
          ["a", "b", "c"],
          %{"x" => 1, "y" => 2},
          %{x: 10, y: 20}
        ])

      :ok = Fluss.AppendWriter.flush(writer)

      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      records = poll_records(scanner, 1)
      assert length(records) == 1

      row = Enum.at(records, 0)[:row]
      assert row[:id] == 1
      assert row[:tags] == ["a", "b", "c"]
      assert row[:attrs] == %{"x" => 1, "y" => 2}
      assert row[:point] == %{x: 10, y: 20}

      cleanup_table(admin, table_name)
    end

    test "round-trips a deeply-nested array<map<string, row>>", %{conn: conn, admin: admin} do
      table_name = "ex_test_deep_nested_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      # array<map<string, row<n:int, label:string>>> — three levels of nesting.
      inner_row = {:row, [{"n", :int}, {"label", :string}]}

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("data", {:array, {:map, :string, inner_row}})

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      # A list of maps; each map value is a row (atom-keyed by field name).
      data = [
        %{"first" => %{n: 1, label: "one"}, "second" => %{n: 2, label: "two"}},
        %{"third" => %{n: 3, label: "three"}}
      ]

      {:ok, _} = Fluss.AppendWriter.append(writer, [1, data])
      :ok = Fluss.AppendWriter.flush(writer)

      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      records = poll_records(scanner, 1)
      assert length(records) == 1

      row = Enum.at(records, 0)[:row]
      assert row[:id] == 1
      assert row[:data] == data

      cleanup_table(admin, table_name)
    end

    test "round-trips nulls at every depth", %{conn: conn, admin: admin} do
      table_name = "ex_test_nested_nulls_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      # All columns are nullable by default (no {:not_null, ...} wrapper), so
      # nulls are allowed both for a whole complex column and for a value nested
      # inside an array element, a map value, or a row field.
      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("whole_array", {:array, :int})
        |> Fluss.Schema.column("arr_with_null", {:array, :int})
        |> Fluss.Schema.column("map_with_null", {:map, :string, :int})
        |> Fluss.Schema.column("row_with_null", {:row, [{"x", :int}, {"y", :int}]})

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      {:ok, _} =
        Fluss.AppendWriter.append(writer, [
          1,
          # whole complex column is null
          nil,
          # null element inside an array
          [10, nil, 30],
          # null value inside a map
          %{"a" => 1, "b" => nil},
          # null field inside a row
          %{x: nil, y: 2}
        ])

      :ok = Fluss.AppendWriter.flush(writer)

      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      records = poll_records(scanner, 1)
      assert length(records) == 1

      row = Enum.at(records, 0)[:row]
      assert row[:id] == 1
      assert row[:whole_array] == nil
      assert row[:arr_with_null] == [10, nil, 30]
      assert row[:map_with_null] == %{"a" => 1, "b" => nil}
      assert row[:row_with_null] == %{x: nil, y: 2}

      cleanup_table(admin, table_name)
    end
  end

  describe "subscribe_buckets" do
    test "subscribe to multiple buckets at once", %{conn: conn, admin: admin} do
      table_name = "ex_test_subscribe_buckets_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("val", :string)

      descriptor = Fluss.TableDescriptor.new!(schema, bucket_count: 3)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      for i <- 1..9 do
        {:ok, _} = Fluss.AppendWriter.append(writer, [i, "v#{i}"])
      end

      :ok = Fluss.AppendWriter.flush(writer)

      scanner = Fluss.LogScanner.new!(table)
      offsets = Map.new(0..2, &{&1, Fluss.earliest_offset()})
      :ok = Fluss.LogScanner.subscribe_buckets(scanner, offsets)

      scan_records = poll_scan_records(scanner, 9)
      records = for s <- scan_records, {_bucket, rows} <- s.records, row <- rows, do: row
      assert length(records) == 9

      ids = records |> Enum.map(fn r -> r[:row][:id] end) |> Enum.sort()
      assert ids == Enum.to_list(1..9)

      buckets = for s <- scan_records, {bucket, _rows} <- s.records, uniq: true, do: bucket

      assert Enum.all?(buckets, &match?(%Fluss.TableBucket{partition_id: nil}, &1))

      # Resuming from next_offsets, passed as is, returns nothing new.
      next_offsets = Enum.reduce(scan_records, %{}, &Map.merge(&2, &1.next_offsets))
      assert next_offsets |> Map.values() |> Enum.sum() == 9

      resumed = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe_buckets(resumed, next_offsets)
      {:ok, ref} = Fluss.LogScanner.poll(resumed, 1_000)
      assert_receive {:fluss_records, ^ref, %Fluss.ScanRecords{records: records}}, 5_000
      assert Enum.all?(records, fn {_bucket, rows} -> rows == [] end)

      cleanup_table(admin, table_name)
    end

    test "rejects offsets saved before the table was recreated", %{conn: conn, admin: admin} do
      table_name = "ex_test_recreated_table_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)
      descriptor = Fluss.TableDescriptor.new!(id_name_schema(), bucket_count: 1)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)
      {:ok, _} = Fluss.AppendWriter.append(writer, [1, "old"])
      :ok = Fluss.AppendWriter.flush(writer)
      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())
      scan_records = poll_scan_records(scanner, 1)
      saved = Enum.reduce(scan_records, %{}, &Map.merge(&2, &1.next_offsets))

      :ok = Fluss.Admin.drop_table(admin, @database, table_name)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      scanner = conn |> Fluss.Table.get!(@database, table_name) |> Fluss.LogScanner.new!()

      assert {:error, %Fluss.Error{code: :client_error, message: message}} =
               Fluss.LogScanner.subscribe_buckets(scanner, saved)

      assert message =~ "the offsets are for table id"

      cleanup_table(admin, table_name)
    end
  end

  describe "poll" do
    test "rejects a poll while one is pending", %{conn: conn, admin: admin} do
      table_name = "ex_test_overlapping_poll_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)
      descriptor = Fluss.TableDescriptor.new!(id_name_schema())
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      {:ok, ref} = Fluss.LogScanner.poll(scanner, 500)
      assert {:error, %Fluss.Error{code: :client_error}} = Fluss.LogScanner.poll(scanner, 500)
      assert_receive {:fluss_records, ^ref, %Fluss.ScanRecords{}}, 5_000

      # The reply released the scanner.
      assert {:ok, _ref} = Fluss.LogScanner.poll(scanner, 500)

      cleanup_table(admin, table_name)
    end

    test "cancels the poll of a process that exits", %{conn: conn, admin: admin} do
      table_name = "ex_test_poll_caller_exits_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)
      descriptor = Fluss.TableDescriptor.new!(id_name_schema())
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      task = Task.async(fn -> Fluss.LogScanner.poll(scanner, 60_000) end)
      assert {:ok, _ref} = Task.await(task)

      # The task has exited, so its 60 s poll is cancelled long before its timeout.
      assert eventually(fn -> match?({:ok, _}, Fluss.LogScanner.poll(scanner, 0)) end)

      cleanup_table(admin, table_name)
    end
  end

  describe "partitioned tables" do
    test "subscribe, scan and unsubscribe partition buckets", %{conn: conn, admin: admin} do
      table_name = "ex_test_partitioned_scan_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("region", :string)

      descriptor =
        Fluss.TableDescriptor.new!(schema, partition_keys: ["region"], bucket_count: 1)

      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      for region <- ["EU", "US"] do
        :ok = Fluss.Admin.create_partition(admin, @database, table_name, %{"region" => region})
      end

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      for {id, region} <- [{1, "EU"}, {2, "EU"}, {3, "US"}],
          do: {:ok, _} = Fluss.AppendWriter.append(writer, [id, region])

      :ok = Fluss.AppendWriter.flush(writer)

      partition_ids =
        admin
        |> Fluss.Admin.list_partition_infos!(@database, table_name)
        |> Map.new(&{&1.partition_name, &1.partition_id})

      scanner = Fluss.LogScanner.new!(table)

      assert {:error, %Fluss.Error{}} =
               Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      offsets = Map.new(partition_ids, fn {_name, id} -> {{id, 0}, Fluss.earliest_offset()} end)
      :ok = Fluss.LogScanner.subscribe_partition_buckets(scanner, offsets)

      scan_records = poll_scan_records(scanner, 3)

      # Partition buckets from next_offsets are accepted as keys.
      next_offsets = Enum.reduce(scan_records, %{}, &Map.merge(&2, &1.next_offsets))

      :ok =
        Fluss.LogScanner.subscribe_partition_buckets(Fluss.LogScanner.new!(table), next_offsets)

      other_table = Map.new(next_offsets, fn {b, o} -> {%{b | table_id: b.table_id + 1}, o} end)

      assert {:error, %Fluss.Error{code: :client_error}} =
               Fluss.LogScanner.subscribe_partition_buckets(scanner, other_table)

      ids_by_partition =
        for s <- scan_records,
            {bucket, rows} <- s.records,
            row <- rows,
            reduce: %{} do
          acc -> Map.update(acc, bucket.partition_id, [row.row.id], &[row.row.id | &1])
        end

      assert Enum.sort(ids_by_partition[partition_ids["EU"]]) == [1, 2]
      assert ids_by_partition[partition_ids["US"]] == [3]

      # EU is unsubscribed: only US, resubscribed from the start, is read.
      :ok = Fluss.LogScanner.unsubscribe_partition(scanner, partition_ids["EU"], 0)
      {:ok, _} = Fluss.AppendWriter.append(writer, [4, "EU"])
      :ok = Fluss.AppendWriter.flush(writer)

      :ok =
        Fluss.LogScanner.subscribe_partition(
          scanner,
          partition_ids["US"],
          0,
          Fluss.earliest_offset()
        )

      assert [%{row: %{id: 3}}] = poll_records(scanner, 1)

      {:ok, ref} = Fluss.LogScanner.poll(scanner, 1_000)
      assert_receive {:fluss_records, ^ref, %Fluss.ScanRecords{records: records}}, 5_000
      refute Enum.any?(records, fn {bucket, _} -> bucket.partition_id == partition_ids["EU"] end)

      cleanup_table(admin, table_name)
    end
  end

  describe "admin operations" do
    test "create and drop database", %{admin: admin} do
      db_name = "ex_test_db_#{:rand.uniform(100_000)}"
      :ok = Fluss.Admin.create_database(admin, db_name, Fluss.DatabaseDescriptor.new())

      {:ok, databases} = Fluss.Admin.list_databases(admin)
      assert db_name in databases

      :ok = Fluss.Admin.drop_database(admin, db_name, ignore_if_not_exists: true)
    end

    test "list tables", %{admin: admin} do
      table_name = "ex_test_list_tables_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      {:ok, tables} = Fluss.Admin.list_tables(admin, @database)
      assert table_name in tables

      cleanup_table(admin, table_name)
    end

    test "table metadata", %{conn: conn, admin: admin} do
      table_name = "ex_test_table_meta_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("name", :string)

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      assert Fluss.Table.has_primary_key?(table) == false
      assert Fluss.Table.column_names(table) == ["id", "name"]

      cleanup_table(admin, table_name)
    end
  end

  describe "scan from offset" do
    test "subscribe from specific offset skips earlier records", %{conn: conn, admin: admin} do
      table_name = "ex_test_scan_offset_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      for i <- 1..5 do
        {:ok, _} = Fluss.AppendWriter.append(writer, [i])
      end

      :ok = Fluss.AppendWriter.flush(writer)

      # Subscribe from offset 3, should skip first 3 records
      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, 3)

      records = poll_records(scanner, 2)
      assert length(records) == 2

      ids = records |> Enum.map(fn r -> r[:row][:id] end) |> Enum.sort()
      assert ids == [4, 5]

      cleanup_table(admin, table_name)
    end

    test "subscribe from the latest offset reads only later records", %{conn: conn, admin: admin} do
      table_name = "ex_test_scan_latest_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)
      descriptor = Fluss.TableDescriptor.new!(id_name_schema(), bucket_count: 1)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)
      for i <- 1..3, do: {:ok, _} = Fluss.AppendWriter.append(writer, [i, "old"])
      :ok = Fluss.AppendWriter.flush(writer)

      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.latest_offset())

      # The first poll resolves "latest" to the end of the log.
      {:ok, ref} = Fluss.LogScanner.poll(scanner, 1_000)
      assert_receive {:fluss_records, ^ref, _}, 5_000

      for i <- 4..5, do: {:ok, _} = Fluss.AppendWriter.append(writer, [i, "new"])
      :ok = Fluss.AppendWriter.flush(writer)

      ids = scanner |> poll_records(2) |> Enum.map(& &1.row.id) |> Enum.sort()
      assert ids == [4, 5]

      cleanup_table(admin, table_name)
    end
  end

  describe "multiple flushes" do
    test "append, flush, append more, flush, scan all", %{conn: conn, admin: admin} do
      table_name = "ex_test_multi_flush_#{:rand.uniform(100_000)}"
      cleanup_table(admin, table_name)

      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("batch", :string)

      descriptor = Fluss.TableDescriptor.new!(schema)
      :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

      table = Fluss.Table.get!(conn, @database, table_name)
      writer = Fluss.AppendWriter.new!(table)

      # First batch
      {:ok, _} = Fluss.AppendWriter.append(writer, [1, "first"])
      {:ok, _} = Fluss.AppendWriter.append(writer, [2, "first"])
      :ok = Fluss.AppendWriter.flush(writer)

      # Second batch
      {:ok, _} = Fluss.AppendWriter.append(writer, [3, "second"])
      {:ok, _} = Fluss.AppendWriter.append(writer, [4, "second"])
      :ok = Fluss.AppendWriter.flush(writer)

      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())

      records = poll_records(scanner, 4)
      assert length(records) == 4

      sorted = Enum.sort_by(records, fn r -> r[:row][:id] end)
      assert Enum.at(sorted, 0)[:row][:batch] == "first"
      assert Enum.at(sorted, 1)[:row][:batch] == "first"
      assert Enum.at(sorted, 2)[:row][:batch] == "second"
      assert Enum.at(sorted, 3)[:row][:batch] == "second"

      cleanup_table(admin, table_name)
    end
  end

  describe "invalid rows" do
    test "rejects nil in a NOT NULL column", ctx do
      schema =
        Fluss.Schema.new()
        |> Fluss.Schema.column("id", :int)
        |> Fluss.Schema.column("name", {:not_null, :string})

      writer = ctx |> create_log_table("not_null", schema) |> Fluss.AppendWriter.new!()

      assert {:error, %Fluss.Error{} = err} = Fluss.AppendWriter.append(writer, [1, nil])
      assert err.message =~ "NOT NULL column `name` must not be nil or omitted"
    end

    test "rejects an improper list", ctx do
      writer =
        ctx
        |> create_log_table("improper", id_name_schema())
        |> Fluss.AppendWriter.new!()

      assert {:error, %Fluss.Error{} = err} = Fluss.AppendWriter.append(writer, [1 | "a"])
      assert err.message =~ "expected a list of values"
    end
  end

  describe "write handle" do
    test "a second wait returns an error", ctx do
      writer =
        ctx
        |> create_log_table("wait_twice", id_name_schema())
        |> Fluss.AppendWriter.new!()

      {:ok, handle} = Fluss.AppendWriter.append(writer, [1, "a"])

      assert :ok = Fluss.WriteHandle.wait(handle)
      assert {:error, %Fluss.Error{} = err} = Fluss.WriteHandle.wait(handle)
      assert err.message =~ "WriteHandle already consumed"
    end
  end

  describe "full write buffer" do
    # A buffer of one batch fills every few writes, which then take the waiting path.
    setup ctx do
      config =
        ctx.config
        |> Fluss.Config.set_writer_dynamic_batch_size_min(1024)
        |> Fluss.Config.set_writer_batch_size(1024)
        |> Fluss.Config.set_writer_buffer_memory_size(1024)

      %{config: config}
    end

    test "writes wait for room instead of failing", ctx do
      conn = Fluss.Connection.new!(ctx.config)
      table = create_log_table(%{ctx | conn: conn}, "full_buffer", id_name_schema())
      writer = Fluss.AppendWriter.new!(table)

      for id <- 1..200 do
        assert {:ok, _handle} = Fluss.AppendWriter.append(writer, [id, String.duplicate("x", 50)])
      end

      assert :ok = Fluss.AppendWriter.flush(writer)
      assert length(scan_all(table, 200)) == 200
    end

    test "a write into a full buffer waits off the scheduler", ctx do
      conn = Fluss.Connection.new!(ctx.config)
      table = create_log_table(%{ctx | conn: conn}, "full_buffer_pending", id_name_schema())
      writer = Fluss.AppendWriter.new!(table)

      results =
        for id <- 1..200,
            do: Fluss.Native.append_writer_append(writer, [id, String.duplicate("x", 50)])

      assert Enum.any?(results, &match?({:pending, _ref}, &1))

      for result <- results do
        assert {:ok, _handle} = Fluss.Native.await_queued(result)
      end
    end

    # Only the retry can return this error; a full buffer on the first try is retried.
    test "a write that waits past the timeout returns an error", ctx do
      conn =
        ctx.config |> Fluss.Config.set_writer_buffer_wait_timeout_ms(1) |> Fluss.Connection.new!()

      table = create_log_table(%{ctx | conn: conn}, "buffer_timeout", id_name_schema())
      writer = Fluss.AppendWriter.new!(table)

      results =
        for id <- 1..200,
            do: Fluss.AppendWriter.append(writer, [id, String.duplicate("x", 50)])

      assert Enum.any?(results, fn
               {:error, %Fluss.Error{message: message}} -> message =~ "buffer exhausted"
               _ -> false
             end)
    end
  end

  defp create_log_table(%{conn: conn, admin: admin}, label, schema) do
    table_name = "ex_test_log_#{label}_#{:rand.uniform(100_000)}"
    cleanup_table(admin, table_name)
    on_exit(fn -> cleanup_table(admin, table_name) end)

    # One bucket so scan_all can read everything from bucket 0.
    descriptor = Fluss.TableDescriptor.new!(schema, bucket_count: 1)
    :ok = Fluss.Admin.create_table(admin, @database, table_name, descriptor)

    Fluss.Table.get!(conn, @database, table_name)
  end

  defp id_name_schema do
    Fluss.Schema.new()
    |> Fluss.Schema.column("id", :int)
    |> Fluss.Schema.column("name", :string)
  end

  defp scan_all(table, expected_count) do
    scanner = Fluss.LogScanner.new!(table)
    :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())
    poll_records(scanner, expected_count)
  end

  defp cleanup_table(admin, table_name) do
    Fluss.Admin.drop_table(admin, @database, table_name, ignore_if_not_exists: true)
  end

  # Retries `check` for up to 2 s.
  defp eventually(check, attempts \\ 20) do
    cond do
      check.() ->
        true

      attempts == 0 ->
        false

      true ->
        Process.sleep(100)
        eventually(check, attempts - 1)
    end
  end
end
