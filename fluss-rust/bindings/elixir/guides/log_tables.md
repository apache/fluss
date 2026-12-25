# Log tables

A log table has no primary key: records are appended and never change.

## Create

```elixir
schema =
  Fluss.Schema.new()
  |> Fluss.Schema.column("ts", :bigint)
  |> Fluss.Schema.column("message", :string)

descriptor = Fluss.TableDescriptor.new!(schema, bucket_count: 3)
:ok = Fluss.Admin.create_table(admin, "my_db", "events", descriptor)

table = Fluss.Table.get!(conn, "my_db", "events")
```

## Write

Values are a list in column order; `nil` is null. See `Fluss.AppendWriter` for per-record acks.

```elixir
writer = Fluss.AppendWriter.new!(table)
Fluss.AppendWriter.append(writer, [1_700_000_000, "hello"])
:ok = Fluss.AppendWriter.flush(writer)
```

When writer ID recovery (`Fluss.Config.set_writer_recover_on_out_of_order_sequence/2`) is enabled,
inspect each write's handle with `Fluss.WriteHandle.wait/1` rather than relying on `flush/1` alone,
since `flush/1` only waits for pending batches to finish without returning per-batch errors:

```elixir
config =
  Fluss.Config.new("127.0.0.1:9123")
  |> Fluss.Config.set_writer_recover_on_out_of_order_sequence(true)

conn = Fluss.Connection.new!(config)
table = Fluss.Table.get!(conn, "my_db", "events")
writer = Fluss.AppendWriter.new!(table)

{:ok, handle} = Fluss.AppendWriter.append(writer, [1_700_000_000, "hello"])
:ok = Fluss.AppendWriter.flush(writer)
:ok = Fluss.WriteHandle.wait(handle)
```

## Read

A scanner subscribes to buckets, each from a starting offset. `Fluss.LogScanner.poll/2`
returns `{:ok, ref}` at once. The result arrives later as a message tagged with `ref`,
holding a `%Fluss.ScanRecords{}` with the records grouped by bucket.

- No new rows before the timeout: every bucket in `records` maps to `[]`, or the map is empty.
- Every record of a log table has `change_type: :append_only`.

A GenServer that reads every bucket from the start:

```elixir
defmodule MyApp.EventsConsumer do
  use GenServer

  def start_link({admin, table}), do: GenServer.start_link(__MODULE__, {admin, table})

  @impl true
  def init({admin, table}) do
    info = Fluss.Admin.get_table_info!(admin, "my_db", "events")
    scanner = Fluss.LogScanner.new!(table)
    # Same keys as next_offsets, so merging replaces a bucket's offset.
    buckets =
      Map.new(0..(info.num_buckets - 1), fn bucket ->
        {%Fluss.TableBucket{table_id: info.table_id, partition_id: nil, bucket_id: bucket},
         Fluss.earliest_offset()}
      end)

    :ok = Fluss.LogScanner.subscribe_buckets(scanner, buckets)
    {:ok, poll(%{scanner: scanner, offsets: buckets})}
  end

  @impl true
  def handle_info({:fluss_records, ref, scan_records}, %{ref: ref} = state) do
    for {_bucket, records} <- scan_records.records, record <- records do
      IO.inspect(record.row)
    end

    # A poll only reports the buckets it read: merge, don't replace.
    {:noreply, poll(%{state | offsets: Map.merge(state.offsets, scan_records.next_offsets)})}
  end

  def handle_info({:fluss_poll_error, ref, error}, %{ref: ref} = state) do
    IO.warn("poll failed: #{Exception.message(error)}")
    # Errors such as an out-of-range offset repeat on every poll: back off.
    Process.send_after(self(), :poll, 1_000)
    {:noreply, state}
  end

  def handle_info(:poll, state), do: {:noreply, poll(state)}

  defp poll(state) do
    {:ok, ref} = Fluss.LogScanner.poll(state.scanner, 1_000)
    Map.put(state, :ref, ref)
  end
end
```

Poll again only after the previous reply arrives. To restart where you left off, save the
merged offsets and pass them to `Fluss.LogScanner.subscribe_buckets/2`.

### Partitioned tables

Subscribe by partition id:

```elixir
{:ok, partitions} = Fluss.Admin.list_partition_infos(admin, "my_db", "events_by_day")

offsets =
  for partition <- partitions, bucket <- 0..(partition.bucket_count - 1), into: %{} do
    {{partition.partition_id, bucket}, Fluss.earliest_offset()}
  end

:ok = Fluss.LogScanner.subscribe_partition_buckets(scanner, offsets)
```

Result buckets carry their `partition_id`. Partitions created later need their own
subscription.
