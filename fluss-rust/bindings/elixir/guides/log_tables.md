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

## Read

A scanner subscribes to buckets, each from a starting offset; `Fluss.LogScanner.poll/2`
delivers records as messages. `{:fluss_records, []}` means nothing arrived before the timeout,
and `:change_type` is always `:append_only` for log tables.

A GenServer that reads every bucket from the start:

```elixir
defmodule MyApp.EventsConsumer do
  use GenServer

  def start_link({admin, table}), do: GenServer.start_link(__MODULE__, {admin, table})

  @impl true
  def init({admin, table}) do
    info = Fluss.Admin.get_table_info!(admin, "my_db", "events")
    scanner = Fluss.LogScanner.new!(table)
    buckets = for b <- 0..(info.num_buckets - 1), do: {b, Fluss.earliest_offset()}
    :ok = Fluss.LogScanner.subscribe_buckets(scanner, buckets)
    send(self(), :poll)
    {:ok, scanner}
  end

  @impl true
  def handle_info(:poll, scanner) do
    :ok = Fluss.LogScanner.poll(scanner, 1_000)
    {:noreply, scanner}
  end

  def handle_info({:fluss_records, records}, scanner) do
    Enum.each(records, &IO.inspect(&1.row))
    send(self(), :poll)
    {:noreply, scanner}
  end

  def handle_info({:fluss_poll_error, error}, scanner) do
    IO.warn("poll failed: #{Exception.message(error)}")
    send(self(), :poll)
    {:noreply, scanner}
  end
end
```

Poll messages don't say which scanner they came from, so give each scanner its own process,
and poll again only after the previous result arrives.

Partitioned log tables can't be scanned yet.

## Consumer groups and saved offsets

```elixir
{:ok, scanner} = Fluss.LogScanner.new(table, group_id: "orders")
bucket = {table_info.table_id, nil, 0}
:ok = Fluss.LogScanner.subscribe_from_committed(scanner, [bucket])
:ok = Fluss.LogScanner.poll(scanner, 1_000)
receive do
  {:fluss_records, records} ->
    Enum.each(records, &process/1)
    {:ok, result} = Fluss.LogScanner.commit_sync(scanner)
    true = result.request.status == :success
    true = Enum.all?(result.buckets, fn {_, outcome} -> outcome.status == :success end)
  {:fluss_poll_error, error} -> raise error
end
```

Explicit commits take `[{bucket, {next_offset, metadata_or_nil}}]`; nil and empty metadata remain distinct. `commit_async/2` enqueues immediately and returns a reference for `{ref, {:ok, result}}`. A subsequent poll or commit delivers completed replies. Use commit_sync/2 when waiting for the final commit. Inspect `result.request` and every `result.buckets` outcome: statuses are `:success`, `:rejected`, `:unknown`, or `:needs_recovery`, with `:error_code` and `:message`. After a possibly late write, the scanner accepts a higher offset for that bucket or the same offset and metadata. An unsafe rewind returns `:needs_recovery`, even after a seek. A late write may cause replay.

Read the saved next offsets with `Fluss.Admin.get_consumer_offsets/3`.
