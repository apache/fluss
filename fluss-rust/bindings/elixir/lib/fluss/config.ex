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

defmodule Fluss.Config do
  @moduledoc """
  Client configuration for connecting to a Fluss cluster.

  Fields left as `nil` use the client's defaults.

  ## Examples

      config = Fluss.Config.new("localhost:9123")

      config =
        Fluss.Config.new("host1:9123,host2:9123")
        |> Fluss.Config.set_writer_batch_size(1_048_576)

  """

  @enforce_keys [:bootstrap_servers]
  # One field per core config key; built once per connection, so the field count is harmless.
  # credo:disable-for-next-line Credo.Check.Warning.StructFieldAmount
  defstruct bootstrap_servers: nil,
            connect_timeout_ms: nil,
            connection_max_idle_time_ms: nil,
            filesystem_security_token_renewal_backoff_ms: nil,
            lookup_batch_timeout_ms: nil,
            lookup_max_batch_size: nil,
            lookup_max_inflight_requests: nil,
            lookup_max_retries: nil,
            lookup_queue_size: nil,
            lookup_retry_backoff_ms: nil,
            lookup_retry_max_backoff_ms: nil,
            remote_file_download_thread_num: nil,
            scanner_io_tmp_dir: nil,
            scanner_log_check_crc: nil,
            scanner_log_fetch_max_bytes: nil,
            scanner_log_fetch_max_bytes_for_bucket: nil,
            scanner_log_fetch_min_bytes: nil,
            scanner_log_fetch_wait_max_time_ms: nil,
            scanner_log_max_poll_records: nil,
            scanner_remote_log_prefetch_num: nil,
            scanner_remote_log_read_concurrency: nil,
            security_protocol: nil,
            security_sasl_mechanism: nil,
            security_sasl_password: nil,
            security_sasl_username: nil,
            writer_acks: nil,
            writer_batch_size: nil,
            writer_batch_timeout_ms: nil,
            writer_bucket_no_key_assigner: nil,
            writer_buffer_memory_size: nil,
            writer_buffer_wait_timeout_ms: nil,
            writer_kv_backpressure_max_throttle_ms: nil,
            writer_dynamic_batch_size_enabled: nil,
            writer_dynamic_batch_size_min: nil,
            writer_dynamic_create_partition_enabled: nil,
            writer_enable_idempotence: nil,
            writer_recover_on_out_of_order_sequence: nil,
            writer_max_inflight_requests_per_bucket: nil,
            writer_request_max_size: nil,
            writer_retries: nil,
            writer_retry_backoff_ms: nil,
            writer_retry_max_backoff_ms: nil

  @type t :: %__MODULE__{
          bootstrap_servers: String.t(),
          connect_timeout_ms: non_neg_integer() | nil,
          connection_max_idle_time_ms: non_neg_integer() | nil,
          filesystem_security_token_renewal_backoff_ms: pos_integer() | nil,
          lookup_batch_timeout_ms: non_neg_integer() | nil,
          lookup_max_batch_size: non_neg_integer() | nil,
          lookup_max_inflight_requests: non_neg_integer() | nil,
          lookup_max_retries: non_neg_integer() | nil,
          lookup_queue_size: non_neg_integer() | nil,
          lookup_retry_backoff_ms: non_neg_integer() | nil,
          lookup_retry_max_backoff_ms: non_neg_integer() | nil,
          remote_file_download_thread_num: non_neg_integer() | nil,
          scanner_io_tmp_dir: String.t() | nil,
          scanner_log_check_crc: boolean() | nil,
          scanner_log_fetch_max_bytes: non_neg_integer() | nil,
          scanner_log_fetch_max_bytes_for_bucket: non_neg_integer() | nil,
          scanner_log_fetch_min_bytes: non_neg_integer() | nil,
          scanner_log_fetch_wait_max_time_ms: non_neg_integer() | nil,
          scanner_log_max_poll_records: non_neg_integer() | nil,
          scanner_remote_log_prefetch_num: non_neg_integer() | nil,
          scanner_remote_log_read_concurrency: non_neg_integer() | nil,
          security_protocol: String.t() | nil,
          security_sasl_mechanism: String.t() | nil,
          security_sasl_password: String.t() | nil,
          security_sasl_username: String.t() | nil,
          writer_acks: String.t() | nil,
          writer_batch_size: non_neg_integer() | nil,
          writer_batch_timeout_ms: non_neg_integer() | nil,
          writer_bucket_no_key_assigner: :sticky | :round_robin | nil,
          writer_buffer_memory_size: non_neg_integer() | nil,
          writer_buffer_wait_timeout_ms: non_neg_integer() | nil,
          writer_kv_backpressure_max_throttle_ms: non_neg_integer() | nil,
          writer_dynamic_batch_size_enabled: boolean() | nil,
          writer_dynamic_batch_size_min: non_neg_integer() | nil,
          writer_dynamic_create_partition_enabled: boolean() | nil,
          writer_enable_idempotence: boolean() | nil,
          writer_recover_on_out_of_order_sequence: boolean() | nil,
          writer_max_inflight_requests_per_bucket: non_neg_integer() | nil,
          writer_request_max_size: non_neg_integer() | nil,
          writer_retries: non_neg_integer() | nil,
          writer_retry_backoff_ms: non_neg_integer() | nil,
          writer_retry_max_backoff_ms: non_neg_integer() | nil
        }

  defguardp is_non_neg_integer(n) when is_integer(n) and n >= 0

  @spec new(String.t()) :: t()
  def new(bootstrap_servers) when is_binary(bootstrap_servers) do
    %__MODULE__{bootstrap_servers: bootstrap_servers}
  end

  @spec default() :: t()
  def default, do: %__MODULE__{bootstrap_servers: ""}

  @spec set_bootstrap_servers(t(), String.t()) :: t()
  def set_bootstrap_servers(%__MODULE__{} = config, servers) when is_binary(servers),
    do: %{config | bootstrap_servers: servers}

  @doc """
  Sets the connection establishment timeout in milliseconds, including TCP connect,
  API negotiation and SASL authentication.
  """
  @spec set_connect_timeout_ms(t(), non_neg_integer()) :: t()
  def set_connect_timeout_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | connect_timeout_ms: ms}

  @doc """
  Sets how long in milliseconds a cached connection may go without reads or writes before it is
  closed, failing the requests still waiting on it with a retriable error. `0` disables closing
  idle connections. Defaults to `600000` (10 minutes).
  """
  @spec set_connection_max_idle_time_ms(t(), non_neg_integer()) :: t()
  def set_connection_max_idle_time_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | connection_max_idle_time_ms: ms}

  @doc """
  Sets the retry delay in milliseconds after a failed filesystem token renewal.
  Defaults to `30_000`. Until the first token is obtained, the delay is capped at `5_000`.
  """
  @spec set_filesystem_security_token_renewal_backoff_ms(t(), pos_integer()) :: t()
  def set_filesystem_security_token_renewal_backoff_ms(%__MODULE__{} = config, ms)
      when is_integer(ms) and ms > 0,
      do: %{config | filesystem_security_token_renewal_backoff_ms: ms}

  @spec set_lookup_batch_timeout_ms(t(), non_neg_integer()) :: t()
  def set_lookup_batch_timeout_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | lookup_batch_timeout_ms: ms}

  @spec set_lookup_max_batch_size(t(), non_neg_integer()) :: t()
  def set_lookup_max_batch_size(%__MODULE__{} = config, size) when is_non_neg_integer(size),
    do: %{config | lookup_max_batch_size: size}

  @spec set_lookup_max_inflight_requests(t(), non_neg_integer()) :: t()
  def set_lookup_max_inflight_requests(%__MODULE__{} = config, n) when is_non_neg_integer(n),
    do: %{config | lookup_max_inflight_requests: n}

  @doc """
  Sets the maximum number of times a lookup is resent after a retriable error. Waiting for a
  bucket's leader is not a retry, so this does not bound how long a lookup waits for one: it is
  not a lookup timeout.
  """
  @spec set_lookup_max_retries(t(), non_neg_integer()) :: t()
  def set_lookup_max_retries(%__MODULE__{} = config, n) when is_non_neg_integer(n),
    do: %{config | lookup_max_retries: n}

  @doc """
  Sets the send queue capacity; new lookups wait when it is full. Each bucket also holds up to
  this many lookups while waiting for a leader. Additional lookups for that bucket fail immediately
  with a buffer exhaustion error. Defaults to `25600`.
  """
  @spec set_lookup_queue_size(t(), non_neg_integer()) :: t()
  def set_lookup_queue_size(%__MODULE__{} = config, size) when is_non_neg_integer(size),
    do: %{config | lookup_queue_size: size}

  @doc """
  Sets the initial delay in milliseconds before a lookup that failed with a retriable error is
  resent, doubling with each retry of that lookup. Also the initial delay before a bucket without a
  known leader is refreshed again, doubling with each refresh of that bucket and shared by its
  lookups. Delays grow up to `lookup_retry_max_backoff_ms`, with +/-20% jitter. `0` resends and
  refreshes immediately. Defaults to `100`.
  """
  @spec set_lookup_retry_backoff_ms(t(), non_neg_integer()) :: t()
  def set_lookup_retry_backoff_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | lookup_retry_backoff_ms: ms}

  @doc """
  Sets the cap in milliseconds for the exponentially growing delays of `lookup_retry_backoff_ms`.
  The +/-20% jitter applies after the cap, so a delay can reach 20% above it. Must not be below
  `lookup_retry_backoff_ms`. Defaults to `1000`.
  """
  @spec set_lookup_retry_max_backoff_ms(t(), non_neg_integer()) :: t()
  def set_lookup_retry_max_backoff_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | lookup_retry_max_backoff_ms: ms}

  @spec set_remote_file_download_thread_num(t(), non_neg_integer()) :: t()
  def set_remote_file_download_thread_num(%__MODULE__{} = config, threads)
      when is_non_neg_integer(threads),
      do: %{config | remote_file_download_thread_num: threads}

  @doc "Sets the parent directory for remote log downloads."
  @spec set_scanner_io_tmp_dir(t(), String.t()) :: t()
  def set_scanner_io_tmp_dir(%__MODULE__{} = config, path) when is_binary(path),
    do: %{config | scanner_io_tmp_dir: path}

  @spec set_scanner_log_check_crc(t(), boolean()) :: t()
  def set_scanner_log_check_crc(%__MODULE__{} = config, enabled)
      when is_boolean(enabled),
      do: %{config | scanner_log_check_crc: enabled}

  @spec set_scanner_log_fetch_max_bytes(t(), non_neg_integer()) :: t()
  def set_scanner_log_fetch_max_bytes(%__MODULE__{} = config, max_bytes)
      when is_non_neg_integer(max_bytes),
      do: %{config | scanner_log_fetch_max_bytes: max_bytes}

  @spec set_scanner_log_fetch_max_bytes_for_bucket(t(), non_neg_integer()) :: t()
  def set_scanner_log_fetch_max_bytes_for_bucket(%__MODULE__{} = config, max_bytes)
      when is_non_neg_integer(max_bytes),
      do: %{config | scanner_log_fetch_max_bytes_for_bucket: max_bytes}

  @spec set_scanner_log_fetch_min_bytes(t(), non_neg_integer()) :: t()
  def set_scanner_log_fetch_min_bytes(%__MODULE__{} = config, min_bytes)
      when is_non_neg_integer(min_bytes),
      do: %{config | scanner_log_fetch_min_bytes: min_bytes}

  @spec set_scanner_log_fetch_wait_max_time_ms(t(), non_neg_integer()) :: t()
  def set_scanner_log_fetch_wait_max_time_ms(%__MODULE__{} = config, wait_ms)
      when is_non_neg_integer(wait_ms),
      do: %{config | scanner_log_fetch_wait_max_time_ms: wait_ms}

  @spec set_scanner_log_max_poll_records(t(), non_neg_integer()) :: t()
  def set_scanner_log_max_poll_records(%__MODULE__{} = config, num) when is_non_neg_integer(num),
    do: %{config | scanner_log_max_poll_records: num}

  @spec set_scanner_remote_log_prefetch_num(t(), non_neg_integer()) :: t()
  def set_scanner_remote_log_prefetch_num(%__MODULE__{} = config, num)
      when is_non_neg_integer(num),
      do: %{config | scanner_remote_log_prefetch_num: num}

  @spec set_scanner_remote_log_read_concurrency(t(), non_neg_integer()) :: t()
  def set_scanner_remote_log_read_concurrency(%__MODULE__{} = config, concurrency)
      when is_non_neg_integer(concurrency),
      do: %{config | scanner_remote_log_read_concurrency: concurrency}

  @spec set_security_protocol(t(), String.t()) :: t()
  def set_security_protocol(%__MODULE__{} = config, protocol) when is_binary(protocol),
    do: %{config | security_protocol: protocol}

  @spec set_security_sasl_mechanism(t(), String.t()) :: t()
  def set_security_sasl_mechanism(%__MODULE__{} = config, mechanism) when is_binary(mechanism),
    do: %{config | security_sasl_mechanism: mechanism}

  @spec set_security_sasl_password(t(), String.t()) :: t()
  def set_security_sasl_password(%__MODULE__{} = config, pass) when is_binary(pass),
    do: %{config | security_sasl_password: pass}

  @spec set_security_sasl_username(t(), String.t()) :: t()
  def set_security_sasl_username(%__MODULE__{} = config, username) when is_binary(username),
    do: %{config | security_sasl_username: username}

  @spec set_writer_acks(t(), String.t()) :: t()
  def set_writer_acks(%__MODULE__{} = config, acks) when is_binary(acks),
    do: %{config | writer_acks: acks}

  @spec set_writer_batch_size(t(), non_neg_integer()) :: t()
  def set_writer_batch_size(%__MODULE__{} = config, size) when is_non_neg_integer(size),
    do: %{config | writer_batch_size: size}

  @spec set_writer_batch_timeout_ms(t(), non_neg_integer()) :: t()
  def set_writer_batch_timeout_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | writer_batch_timeout_ms: ms}

  @spec set_writer_bucket_no_key_assigner(t(), :sticky | :round_robin) :: t()
  def set_writer_bucket_no_key_assigner(%__MODULE__{} = config, assigner)
      when assigner in [:sticky, :round_robin],
      do: %{config | writer_bucket_no_key_assigner: assigner}

  @spec set_writer_buffer_memory_size(t(), non_neg_integer()) :: t()
  def set_writer_buffer_memory_size(%__MODULE__{} = config, size) when is_non_neg_integer(size),
    do: %{config | writer_buffer_memory_size: size}

  @spec set_writer_buffer_wait_timeout_ms(t(), non_neg_integer()) :: t()
  def set_writer_buffer_wait_timeout_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | writer_buffer_wait_timeout_ms: ms}

  @spec set_writer_kv_backpressure_max_throttle_ms(t(), non_neg_integer()) :: t()
  def set_writer_kv_backpressure_max_throttle_ms(%__MODULE__{} = config, ms)
      when is_non_neg_integer(ms),
      do: %{config | writer_kv_backpressure_max_throttle_ms: ms}

  @spec set_writer_dynamic_batch_size_enabled(t(), boolean()) :: t()
  def set_writer_dynamic_batch_size_enabled(%__MODULE__{} = config, enabled)
      when is_boolean(enabled),
      do: %{config | writer_dynamic_batch_size_enabled: enabled}

  @spec set_writer_dynamic_batch_size_min(t(), non_neg_integer()) :: t()
  def set_writer_dynamic_batch_size_min(%__MODULE__{} = config, size)
      when is_non_neg_integer(size),
      do: %{config | writer_dynamic_batch_size_min: size}

  @spec set_writer_dynamic_create_partition_enabled(t(), boolean()) :: t()
  def set_writer_dynamic_create_partition_enabled(%__MODULE__{} = config, enabled)
      when is_boolean(enabled),
      do: %{config | writer_dynamic_create_partition_enabled: enabled}

  @spec set_writer_enable_idempotence(t(), boolean()) :: t()
  def set_writer_enable_idempotence(%__MODULE__{} = config, enabled)
      when is_boolean(enabled),
      do: %{config | writer_enable_idempotence: enabled}

  @doc """
  Enables or disables writer ID recovery on `:out_of_order_sequence_exception` after idle writer state
  expires on the server (default `false`; requires idempotence enabled).

  A retriable write RPC that might still reach the server (such as a timeout) continues retrying
  under the original writer ID, but permanently prevents future writer ID rotation even if a retry
  succeeds; aborting a sequenced batch for a dropped table also permanently prevents future
  rotation without immediately stopping other writes. A later batch's ACK cannot confirm an earlier
  rejected batch.

  Pre-send failures, `:disk_write_locked`, and `:historical_partition_throttled` fail only that
  batch when the rejected tail sequence can be reclaimed (no prior uncertain attempt and no later
  batch sequenced on that bucket); if retries are exhausted and tail reclamation is impossible, the
  shared writer stops fatally. Non-retriable bucket errors without a prior uncertain attempt fail
  only that batch (`:record_too_large_exception` and other proven pre-append rejections adjust
  sequences on that bucket; unprovable errors such as `:unknown_server_error` do not roll back the
  sequence). Pending writes aborted for a dropped table (`:table_not_exist`) or retries targeting a
  replaced partition ID (`:partition_not_exists`) fail only the affected batches.

  Client-side `:invalid_bucket_routing` before sending fresh records can be retried with the same
  writer. Server-side `:invalid_bucket_routing`, non-reclaimable exhausted retriable errors,
  failures after an uncertain attempt, terminal request-level failures other than a reclaimable
  `:disk_write_locked` or `:historical_partition_throttled`, and unrecoverable out-of-order errors
  stop the shared writer across all buckets and tables.

  The triggering batch reports its own error. If recovery fails, batches awaiting replay after
  a sequence rejection report the recovery error.
  Explicit acknowledgements in the same response remain successful. With no earlier uncertain
  attempt, a non-retriable pre-append bucket rejection keeps its own error even if retries remain.
  `:disk_write_locked` and `:historical_partition_throttled` keep their own errors once retries
  are exhausted, provided no earlier attempt was uncertain.

  Other aborted writes and new sends fail with a client error (code `-2`). Check the message for
  the cause of closure and whether the write was unsent or its delivery outcome is unknown.
  A final rejection cannot rule out an append during an earlier timed-out attempt.
  Check each write with `Fluss.WriteHandle.wait/1` because `flush/1` does not report individual
  errors. Avoid blindly replaying writes with unknown outcomes. Open a new connection to resume
  writing.
  """
  @spec set_writer_recover_on_out_of_order_sequence(t(), boolean()) :: t()
  def set_writer_recover_on_out_of_order_sequence(%__MODULE__{} = config, enabled)
      when is_boolean(enabled),
      do: %{config | writer_recover_on_out_of_order_sequence: enabled}

  @spec set_writer_max_inflight_requests_per_bucket(t(), non_neg_integer()) :: t()
  def set_writer_max_inflight_requests_per_bucket(%__MODULE__{} = config, n)
      when is_non_neg_integer(n),
      do: %{config | writer_max_inflight_requests_per_bucket: n}

  @spec set_writer_request_max_size(t(), non_neg_integer()) :: t()
  def set_writer_request_max_size(%__MODULE__{} = config, size) when is_non_neg_integer(size),
    do: %{config | writer_request_max_size: size}

  @spec set_writer_retries(t(), non_neg_integer()) :: t()
  def set_writer_retries(%__MODULE__{} = config, n) when is_non_neg_integer(n),
    do: %{config | writer_retries: n}

  @spec set_writer_retry_backoff_ms(t(), non_neg_integer()) :: t()
  def set_writer_retry_backoff_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | writer_retry_backoff_ms: ms}

  @spec set_writer_retry_max_backoff_ms(t(), non_neg_integer()) :: t()
  def set_writer_retry_max_backoff_ms(%__MODULE__{} = config, ms) when is_non_neg_integer(ms),
    do: %{config | writer_retry_max_backoff_ms: ms}

  @spec get_bootstrap_servers(t()) :: String.t()
  def get_bootstrap_servers(%__MODULE__{bootstrap_servers: servers}), do: servers
end

defimpl Inspect, for: Fluss.Config do
  import Inspect.Algebra

  def inspect(%Fluss.Config{} = config, opts) do
    sanitized = %{config | security_sasl_password: redact(config.security_sasl_password)}

    fields = sanitized |> Map.from_struct() |> Map.to_list()

    container_doc(
      "%Fluss.Config{",
      fields,
      "}",
      opts,
      fn {key, value}, opts ->
        concat([Atom.to_string(key), ": ", to_doc(value, opts)])
      end,
      separator: ","
    )
  end

  defp redact(nil), do: nil
  defp redact(_), do: "[REDACTED]"
end
