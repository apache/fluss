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

defmodule Fluss.LogScanner do
  @moduledoc """
  Scanner for reading records from a log table, or the changelog of a primary key table.

  Subscribe to buckets, each from an offset, then poll. Partitioned tables use
  `subscribe_partition/4` and `subscribe_partition_buckets/2`, with ids from
  `Fluss.Admin.list_partition_infos/4`.

  `poll/2` returns `{:ok, ref}` at once, then sends the caller one of:

    * `{:fluss_records, ref, %Fluss.ScanRecords{}}` (no new rows: every bucket maps to `[]`,
      or there are no buckets);
    * `{:fluss_poll_error, ref, %Fluss.Error{}}`.

  One poll at a time: `poll/2` returns an error until the previous reply is sent. If the
  caller exits mid-poll, the poll is cancelled and its records are lost; resubscribe from the
  last `next_offsets` you processed.

  Subscription changes apply from the next poll. Subscribing an already subscribed bucket
  moves it to the new offset. A bucket the table doesn't have, or a dropped partition, is
  accepted but returns nothing.

  ## Examples

      scanner = Fluss.LogScanner.new!(table)
      :ok = Fluss.LogScanner.subscribe(scanner, 0, Fluss.earliest_offset())
      {:ok, ref} = Fluss.LogScanner.poll(scanner, 5_000)

      receive do
        {:fluss_records, ^ref, %Fluss.ScanRecords{records: records}} ->
          for {_bucket, rows} <- records, record <- rows, do: IO.inspect(record.row)

        {:fluss_poll_error, ^ref, %Fluss.Error{} = error} ->
          IO.puts("poll failed: \#{Exception.message(error)}")
      end

  """

  import Fluss.ArgumentValidation, only: [validate_integer!: 3]

  alias Fluss.Native

  @type t :: reference()

  @max_i32 0x7FFFFFFF
  @i64 -0x8000000000000000..0x7FFFFFFFFFFFFFFF
  @max_u64 0xFFFFFFFFFFFFFFFF

  @spec new(Fluss.Table.t()) :: {:ok, t()} | {:error, Fluss.Error.t()}
  def new(table) do
    case Native.log_scanner_new(table) do
      {:error, _} = error -> error
      scanner -> {:ok, scanner}
    end
  end

  @spec new!(Fluss.Table.t()) :: t()
  def new!(table) do
    case new(table) do
      {:ok, scanner} -> scanner
      {:error, %Fluss.Error{} = error} -> raise error
    end
  end

  @doc """
  Subscribes to a bucket of a non-partitioned table, from `offset`,
  `Fluss.earliest_offset/0` or `Fluss.latest_offset/0`.
  """
  @spec subscribe(t(), non_neg_integer(), integer()) :: :ok | {:error, Fluss.Error.t()}
  def subscribe(scanner, bucket, offset) do
    bucket = validate_bucket!(bucket)
    offset = validate_offset!(offset)

    scanner
    |> Native.log_scanner_subscribe(bucket, offset)
    |> Native.await_nif()
  end

  @doc """
  `subscribe/3` for several buckets: `%{bucket => offset}`, e.g. from
  `Fluss.Admin.list_offsets/5`. Keys can also be `%Fluss.TableBucket{}`, so a saved
  `next_offsets` can be passed as is. Offsets of another table, such as one dropped and
  recreated since, return an error.
  """
  @spec subscribe_buckets(t(), %{(non_neg_integer() | Fluss.TableBucket.t()) => integer()}) ::
          :ok | {:error, Fluss.Error.t()}
  def subscribe_buckets(scanner, bucket_offsets) do
    plain_offsets =
      validate_offsets_map!(bucket_offsets, "%{bucket => offset}", &validate_bucket_key!/1)

    with :ok <- check_table_ids(scanner, bucket_offsets) do
      scanner
      |> Native.log_scanner_subscribe_buckets(plain_offsets)
      |> Native.await_nif()
    end
  end

  @doc """
  Subscribes to a bucket of one partition.
  """
  @spec subscribe_partition(t(), integer(), non_neg_integer(), integer()) ::
          :ok | {:error, Fluss.Error.t()}
  def subscribe_partition(scanner, partition_id, bucket, offset) do
    partition_id = validate_partition_id!(partition_id)
    bucket = validate_bucket!(bucket)
    offset = validate_offset!(offset)

    scanner
    |> Native.log_scanner_subscribe_partition(partition_id, bucket, offset)
    |> Native.await_nif()
  end

  @doc """
  `subscribe_partition/4` for several buckets: `%{{partition_id, bucket} => offset}`. Keys can
  also be `%Fluss.TableBucket{}`, as in `next_offsets`.
  """
  @spec subscribe_partition_buckets(t(), %{
          ({integer(), non_neg_integer()} | Fluss.TableBucket.t()) => integer()
        }) :: :ok | {:error, Fluss.Error.t()}
  def subscribe_partition_buckets(scanner, partition_bucket_offsets) do
    plain_offsets =
      validate_offsets_map!(
        partition_bucket_offsets,
        "%{{partition_id, bucket} => offset}",
        &validate_partition_bucket_key!/1
      )

    with :ok <- check_table_ids(scanner, partition_bucket_offsets) do
      scanner
      |> Native.log_scanner_subscribe_partition_buckets(plain_offsets)
      |> Native.await_nif()
    end
  end

  @spec unsubscribe(t(), non_neg_integer()) :: :ok | {:error, Fluss.Error.t()}
  def unsubscribe(scanner, bucket) do
    bucket = validate_bucket!(bucket)

    scanner
    |> Native.log_scanner_unsubscribe(bucket)
    |> Native.await_nif()
  end

  @spec unsubscribe_partition(t(), integer(), non_neg_integer()) ::
          :ok | {:error, Fluss.Error.t()}
  def unsubscribe_partition(scanner, partition_id, bucket) do
    partition_id = validate_partition_id!(partition_id)
    bucket = validate_bucket!(bucket)

    scanner
    |> Native.log_scanner_unsubscribe_partition(partition_id, bucket)
    |> Native.await_nif()
  end

  @doc """
  Polls for up to `timeout_ms`. Returns `{:ok, ref}` at once; the result arrives as a message
  (see the moduledoc).
  """
  @spec poll(t(), non_neg_integer()) :: {:ok, reference()} | {:error, Fluss.Error.t()}
  def poll(scanner, timeout_ms) do
    timeout_ms = validate_integer!(timeout_ms, 0..@max_u64, "timeout")

    case Native.log_scanner_poll(scanner, timeout_ms) do
      {:error, _} = error -> error
      ref -> {:ok, ref}
    end
  end

  # Core accepts any bucket and then scans nothing, silently; negatives are clearly malformed,
  # so they're rejected (a too-high bucket isn't: partitions can differ in bucket count).
  # A bad partition id or offset gets a clear error from the server: only the type is checked.
  defp validate_bucket!(bucket), do: validate_integer!(bucket, 0..@max_i32, "bucket")

  defp validate_partition_id!(partition_id),
    do: validate_integer!(partition_id, @i64, "partition id")

  defp validate_offset!(offset), do: validate_integer!(offset, @i64, "offset")

  defp check_table_ids(scanner, offsets) do
    table_ids = for {%Fluss.TableBucket{table_id: id}, _offset} <- offsets, uniq: true, do: id
    Native.log_scanner_check_table_ids(scanner, table_ids)
  end

  # A %Fluss.TableBucket{} key (e.g. from next_offsets) becomes the plain key.
  defp validate_bucket_key!(%Fluss.TableBucket{bucket_id: bucket}), do: validate_bucket!(bucket)
  defp validate_bucket_key!(bucket), do: validate_bucket!(bucket)

  defp validate_partition_bucket_key!(%Fluss.TableBucket{partition_id: id, bucket_id: bucket}),
    do: validate_partition_bucket_key!({id, bucket})

  defp validate_partition_bucket_key!({partition_id, bucket}),
    do: {validate_partition_id!(partition_id), validate_bucket!(bucket)}

  defp validate_partition_bucket_key!(key) do
    raise ArgumentError, "expected a {partition_id, bucket} key, got: #{inspect(key)}"
  end

  defp validate_offsets_map!(offsets, _shape, validate_key)
       when is_map(offsets) and not is_struct(offsets) do
    validated =
      Map.new(offsets, fn {key, offset} -> {validate_key.(key), validate_offset!(offset)} end)

    # A bucket given as a number and as a %Fluss.TableBucket{} would keep only one offset.
    if map_size(validated) != map_size(offsets) do
      raise ArgumentError, "expected each bucket once, got: #{inspect(offsets)}"
    end

    validated
  end

  defp validate_offsets_map!(offsets, shape, _validate_key) do
    raise ArgumentError, "expected a map #{shape}, got: #{inspect(offsets)}"
  end
end
