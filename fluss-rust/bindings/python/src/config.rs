// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::*;
use pyo3::types::PyDict;

/// Configuration for Fluss client
#[pyclass(from_py_object)]
#[derive(Clone)]
pub struct Config {
    inner: fcore::config::Config,
}

#[pymethods]
impl Config {
    /// Create a new Config with optional properties from a dictionary
    #[new]
    #[pyo3(signature = (properties = None))]
    fn new(properties: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let mut config = fcore::config::Config::default();

        if let Some(props) = properties {
            for item in props.iter() {
                let key: String = item.0.extract()?;
                let value: String = item.1.extract()?;

                match key.as_str() {
                    "bootstrap.servers" => {
                        config.bootstrap_servers = value;
                    }
                    "writer.request-max-size" => {
                        config.writer_request_max_size = value.parse::<i32>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "writer.acks" => {
                        config.writer_acks = value;
                    }
                    "writer.retries" => {
                        config.writer_retries = value.parse::<i32>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "writer.batch-size" => {
                        config.writer_batch_size = value.parse::<i32>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "writer.dynamic-batch-size.enabled" => {
                        config.writer_dynamic_batch_size_enabled = match value.as_str() {
                            "true" => true,
                            "false" => false,
                            other => {
                                return Err(FlussError::new_err(format!(
                                    "Invalid value '{other}' for '{key}', expected 'true' or 'false'"
                                )));
                            }
                        };
                    }
                    "writer.dynamic-batch-size-min" => {
                        config.writer_dynamic_batch_size_min =
                            value.parse::<i32>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "writer.batch-timeout-ms" => {
                        config.writer_batch_timeout_ms = value.parse::<i64>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "scanner.remote-log.prefetch-num" => {
                        config.scanner_remote_log_prefetch_num =
                            value.parse::<usize>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "remote-file.download-thread-num" => {
                        config.remote_file_download_thread_num =
                            value.parse::<usize>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "filesystem.security-token.renewal-backoff-ms" => {
                        config.filesystem_security_token_renewal_backoff_ms =
                            value.parse::<u64>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "scanner.remote-log.read-concurrency" => {
                        config.scanner_remote_log_read_concurrency =
                            value.parse::<usize>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "scanner.io.tmpdir" => {
                        config.scanner_io_tmp_dir = Some(value);
                    }
                    "scanner.log.max-poll-records" => {
                        config.scanner_log_max_poll_records =
                            value.parse::<usize>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "scanner.log.fetch.max-bytes" => {
                        config.scanner_log_fetch_max_bytes = value.parse::<i32>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "scanner.log.fetch.min-bytes" => {
                        config.scanner_log_fetch_min_bytes = value.parse::<i32>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "scanner.log.fetch.wait-max-time-ms" => {
                        config.scanner_log_fetch_wait_max_time_ms =
                            value.parse::<i32>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "scanner.log.fetch.max-bytes-for-bucket" => {
                        config.scanner_log_fetch_max_bytes_for_bucket =
                            value.parse::<i32>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "scanner.log.check-crc" => {
                        config.scanner_log_check_crc = match value.as_str() {
                            "true" => true,
                            "false" => false,
                            other => {
                                return Err(FlussError::new_err(format!(
                                    "Invalid value '{other}' for '{key}', expected 'true' or 'false'"
                                )));
                            }
                        };
                    }
                    "writer.enable-idempotence" => {
                        config.writer_enable_idempotence = match value.as_str() {
                            "true" => true,
                            "false" => false,
                            other => {
                                return Err(FlussError::new_err(format!(
                                    "Invalid value '{other}' for '{key}', expected 'true' or 'false'"
                                )));
                            }
                        };
                    }
                    "writer.recover-on-out-of-order-sequence" => {
                        config.writer_recover_on_out_of_order_sequence = match value.as_str() {
                            "true" => true,
                            "false" => false,
                            other => {
                                return Err(FlussError::new_err(format!(
                                    "Invalid value '{other}' for '{key}', expected 'true' or 'false'"
                                )));
                            }
                        };
                    }
                    "writer.max-inflight-requests-per-bucket" => {
                        config.writer_max_inflight_requests_per_bucket =
                            value.parse::<usize>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "writer.buffer.memory-size" => {
                        config.writer_buffer_memory_size = value.parse::<usize>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "writer.buffer.wait-timeout-ms" => {
                        config.writer_buffer_wait_timeout_ms =
                            value.parse::<u64>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "writer.kv-backpressure.max-throttle-ms" => {
                        config.writer_kv_backpressure_max_throttle_ms =
                            value.parse::<u64>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "writer.retry-backoff-ms" => {
                        config.writer_retry_backoff_ms = value.parse::<u64>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "writer.retry-max-backoff-ms" => {
                        config.writer_retry_max_backoff_ms = value.parse::<u64>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "writer.dynamic-create-partition.enabled" => {
                        config.writer_dynamic_create_partition_enabled = match value.as_str() {
                            "true" => true,
                            "false" => false,
                            other => {
                                return Err(FlussError::new_err(format!(
                                    "Invalid value '{other}' for '{key}', expected 'true' or 'false'"
                                )));
                            }
                        };
                    }
                    "writer.bucket.no-key-assigner" => {
                        config.writer_bucket_no_key_assigner =
                            value.parse::<fcore::config::NoKeyAssigner>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "lookup.queue-size" => {
                        config.lookup_queue_size = value.parse::<usize>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "lookup.max-batch-size" => {
                        config.lookup_max_batch_size = value.parse::<usize>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "lookup.batch-timeout-ms" => {
                        config.lookup_batch_timeout_ms = value.parse::<u64>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "lookup.max-inflight-requests" => {
                        config.lookup_max_inflight_requests =
                            value.parse::<usize>().map_err(|e| {
                                FlussError::new_err(format!(
                                    "Invalid value '{value}' for '{key}': {e}"
                                ))
                            })?;
                    }
                    "lookup.max-retries" => {
                        config.lookup_max_retries = value.parse::<i32>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "lookup.retry-backoff-ms" => {
                        config.lookup_retry_backoff_ms = value.parse::<u64>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "lookup.retry-max-backoff-ms" => {
                        config.lookup_retry_max_backoff_ms = value.parse::<u64>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "connect-timeout" => {
                        config.connect_timeout_ms = value.parse::<u64>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "connection.max-idle-time-ms" => {
                        config.connection_max_idle_time_ms = value.parse::<u64>().map_err(|e| {
                            FlussError::new_err(format!("Invalid value '{value}' for '{key}': {e}"))
                        })?;
                    }
                    "security.protocol" => {
                        config.security_protocol = value;
                    }
                    "security.sasl.mechanism" => {
                        config.security_sasl_mechanism = value;
                    }
                    "security.sasl.username" => {
                        config.security_sasl_username = value;
                    }
                    "security.sasl.password" => {
                        config.security_sasl_password = value;
                    }
                    "security.sasl.authorization-id" => {
                        config.security_sasl_authorization_id = Some(value);
                    }
                    _ => {
                        return Err(FlussError::new_err(format!("Unknown property: {key}")));
                    }
                }
            }
        }

        Ok(Self { inner: config })
    }

    /// Get the bootstrap servers
    #[getter]
    fn bootstrap_servers(&self) -> String {
        self.inner.bootstrap_servers.clone()
    }

    /// Set the bootstrap servers
    #[setter]
    fn set_bootstrap_servers(&mut self, server: String) {
        self.inner.bootstrap_servers = server;
    }

    /// Get the writer request max size
    #[getter]
    fn writer_request_max_size(&self) -> i32 {
        self.inner.writer_request_max_size
    }

    /// Set the writer request max size
    #[setter]
    fn set_writer_request_max_size(&mut self, size: i32) {
        self.inner.writer_request_max_size = size;
    }

    /// Get the writer acks
    #[getter]
    fn writer_acks(&self) -> String {
        self.inner.writer_acks.clone()
    }

    /// Set the writer acks
    #[setter]
    fn set_writer_acks(&mut self, acks: String) {
        self.inner.writer_acks = acks;
    }

    /// Get the writer retries
    #[getter]
    fn writer_retries(&self) -> i32 {
        self.inner.writer_retries
    }

    /// Set the writer retries
    #[setter]
    fn set_writer_retries(&mut self, retries: i32) {
        self.inner.writer_retries = retries;
    }

    /// Get the writer batch size
    #[getter]
    fn writer_batch_size(&self) -> i32 {
        self.inner.writer_batch_size
    }

    /// Set the writer batch size
    #[setter]
    fn set_writer_batch_size(&mut self, size: i32) {
        self.inner.writer_batch_size = size;
    }

    /// Get whether the per-table dynamic batch size estimator is enabled
    #[getter]
    fn writer_dynamic_batch_size_enabled(&self) -> bool {
        self.inner.writer_dynamic_batch_size_enabled
    }

    /// Set whether the per-table dynamic batch size estimator is enabled
    #[setter]
    fn set_writer_dynamic_batch_size_enabled(&mut self, enabled: bool) {
        self.inner.writer_dynamic_batch_size_enabled = enabled;
    }

    /// Get the lower bound used by the dynamic batch size estimator
    #[getter]
    fn writer_dynamic_batch_size_min(&self) -> i32 {
        self.inner.writer_dynamic_batch_size_min
    }

    /// Set the lower bound used by the dynamic batch size estimator
    #[setter]
    fn set_writer_dynamic_batch_size_min(&mut self, size: i32) {
        self.inner.writer_dynamic_batch_size_min = size;
    }

    /// Get the scanner remote log prefetch num
    #[getter]
    fn scanner_remote_log_prefetch_num(&self) -> usize {
        self.inner.scanner_remote_log_prefetch_num
    }

    /// Set the scanner remote log prefetch num
    #[setter]
    fn set_scanner_remote_log_prefetch_num(&mut self, num: usize) {
        self.inner.scanner_remote_log_prefetch_num = num;
    }

    /// Get the remote file download thread num
    #[getter]
    fn remote_file_download_thread_num(&self) -> usize {
        self.inner.remote_file_download_thread_num
    }

    /// Set the remote file download thread num
    #[setter]
    fn set_remote_file_download_thread_num(&mut self, num: usize) {
        self.inner.remote_file_download_thread_num = num;
    }

    /// Retry delay in milliseconds after a failed filesystem token renewal.
    #[getter]
    fn filesystem_security_token_renewal_backoff_ms(&self) -> u64 {
        self.inner.filesystem_security_token_renewal_backoff_ms
    }

    #[setter]
    fn set_filesystem_security_token_renewal_backoff_ms(&mut self, backoff: u64) {
        self.inner.filesystem_security_token_renewal_backoff_ms = backoff;
    }

    /// Get the scanner remote log read concurrency
    #[getter]
    fn scanner_remote_log_read_concurrency(&self) -> usize {
        self.inner.scanner_remote_log_read_concurrency
    }

    /// Set the scanner remote log read concurrency
    #[setter]
    fn set_scanner_remote_log_read_concurrency(&mut self, num: usize) {
        self.inner.scanner_remote_log_read_concurrency = num;
    }

    /// Parent directory for remote log downloads.
    /// None uses the OS temporary directory plus `/fluss`.
    #[getter]
    fn scanner_io_tmp_dir(&self) -> Option<String> {
        self.inner.scanner_io_tmp_dir.clone()
    }

    #[setter]
    fn set_scanner_io_tmp_dir(&mut self, path: Option<String>) {
        self.inner.scanner_io_tmp_dir = path;
    }

    /// Get the scanner log max poll records
    #[getter]
    fn scanner_log_max_poll_records(&self) -> usize {
        self.inner.scanner_log_max_poll_records
    }

    /// Set the scanner log max poll records
    #[setter]
    fn set_scanner_log_max_poll_records(&mut self, num: usize) {
        self.inner.scanner_log_max_poll_records = num;
    }

    /// Get the writer batch timeout in milliseconds
    #[getter]
    fn writer_batch_timeout_ms(&self) -> i64 {
        self.inner.writer_batch_timeout_ms
    }

    /// Set the writer batch timeout in milliseconds
    #[setter]
    fn set_writer_batch_timeout_ms(&mut self, timeout: i64) {
        self.inner.writer_batch_timeout_ms = timeout;
    }

    /// Get the bucket assignment strategy for tables without bucket keys
    #[getter]
    fn writer_bucket_no_key_assigner(&self) -> String {
        self.inner.writer_bucket_no_key_assigner.to_string()
    }

    /// Set the bucket assignment strategy for tables without bucket keys
    #[setter]
    fn set_writer_bucket_no_key_assigner(&mut self, value: String) -> PyResult<()> {
        self.inner.writer_bucket_no_key_assigner =
            value.parse::<fcore::config::NoKeyAssigner>().map_err(|e| {
                FlussError::new_err(format!(
                    "Invalid value '{value}' for 'writer.bucket.no-key-assigner': {e}"
                ))
            })?;
        Ok(())
    }

    /// Get whether writes create the partitions they target that don't exist yet
    #[getter]
    fn writer_dynamic_create_partition_enabled(&self) -> bool {
        self.inner.writer_dynamic_create_partition_enabled
    }

    /// Set whether writes create the partitions they target that don't exist yet
    #[setter]
    fn set_writer_dynamic_create_partition_enabled(&mut self, enabled: bool) {
        self.inner.writer_dynamic_create_partition_enabled = enabled;
    }

    /// Get whether idempotent writes are enabled
    #[getter]
    fn writer_enable_idempotence(&self) -> bool {
        self.inner.writer_enable_idempotence
    }

    /// Set whether idempotent writes are enabled
    #[setter]
    fn set_writer_enable_idempotence(&mut self, enabled: bool) {
        self.inner.writer_enable_idempotence = enabled;
    }

    /// Get whether idempotent writes recover with a new writer ID on OutOfOrderSequenceException
    #[getter]
    fn writer_recover_on_out_of_order_sequence(&self) -> bool {
        self.inner.writer_recover_on_out_of_order_sequence
    }

    /// Set whether idempotent writes recover with a new writer ID on OutOfOrderSequenceException
    #[setter]
    fn set_writer_recover_on_out_of_order_sequence(&mut self, enabled: bool) {
        self.inner.writer_recover_on_out_of_order_sequence = enabled;
    }

    /// Get the max in-flight requests per bucket
    #[getter]
    fn writer_max_inflight_requests_per_bucket(&self) -> usize {
        self.inner.writer_max_inflight_requests_per_bucket
    }

    /// Set the max in-flight requests per bucket
    #[setter]
    fn set_writer_max_inflight_requests_per_bucket(&mut self, num: usize) {
        self.inner.writer_max_inflight_requests_per_bucket = num;
    }

    /// Get the writer buffer memory size
    #[getter]
    fn writer_buffer_memory_size(&self) -> usize {
        self.inner.writer_buffer_memory_size
    }

    /// Set the writer buffer memory size
    #[setter]
    fn set_writer_buffer_memory_size(&mut self, size: usize) {
        self.inner.writer_buffer_memory_size = size;
    }

    /// Get the writer buffer wait timeout in milliseconds
    #[getter]
    fn writer_buffer_wait_timeout_ms(&self) -> u64 {
        self.inner.writer_buffer_wait_timeout_ms
    }

    /// Set the writer buffer wait timeout in milliseconds
    #[setter]
    fn set_writer_buffer_wait_timeout_ms(&mut self, timeout: u64) {
        self.inner.writer_buffer_wait_timeout_ms = timeout;
    }

    /// Get the maximum KV backpressure throttle in milliseconds
    #[getter]
    fn writer_kv_backpressure_max_throttle_ms(&self) -> u64 {
        self.inner.writer_kv_backpressure_max_throttle_ms
    }

    /// Set the maximum KV backpressure throttle in milliseconds
    #[setter]
    fn set_writer_kv_backpressure_max_throttle_ms(&mut self, timeout: u64) {
        self.inner.writer_kv_backpressure_max_throttle_ms = timeout;
    }

    /// Get the base writer retry backoff in milliseconds
    #[getter]
    fn writer_retry_backoff_ms(&self) -> u64 {
        self.inner.writer_retry_backoff_ms
    }

    /// Set the base writer retry backoff in milliseconds
    #[setter]
    fn set_writer_retry_backoff_ms(&mut self, backoff: u64) {
        self.inner.writer_retry_backoff_ms = backoff;
    }

    /// Get the maximum writer retry backoff in milliseconds
    #[getter]
    fn writer_retry_max_backoff_ms(&self) -> u64 {
        self.inner.writer_retry_max_backoff_ms
    }

    /// Set the maximum writer retry backoff in milliseconds
    #[setter]
    fn set_writer_retry_max_backoff_ms(&mut self, backoff: u64) {
        self.inner.writer_retry_max_backoff_ms = backoff;
    }

    /// Get the connection establishment timeout in milliseconds, including TCP connect,
    /// API negotiation and SASL authentication
    #[getter]
    fn connect_timeout_ms(&self) -> u64 {
        self.inner.connect_timeout_ms
    }

    /// Set the connection establishment timeout in milliseconds, including TCP connect,
    /// API negotiation and SASL authentication
    #[setter]
    fn set_connect_timeout_ms(&mut self, timeout: u64) {
        self.inner.connect_timeout_ms = timeout;
    }

    /// Get the time in milliseconds after which idle cached connections are closed
    #[getter]
    fn connection_max_idle_time_ms(&self) -> u64 {
        self.inner.connection_max_idle_time_ms
    }

    /// Set the time in milliseconds after which idle cached connections are closed, or 0 to
    /// disable closing idle connections
    #[setter]
    fn set_connection_max_idle_time_ms(&mut self, max_idle_time: u64) {
        self.inner.connection_max_idle_time_ms = max_idle_time;
    }

    /// Get the security protocol
    #[getter]
    fn security_protocol(&self) -> String {
        self.inner.security_protocol.clone()
    }

    /// Set the security protocol
    #[setter]
    fn set_security_protocol(&mut self, protocol: String) {
        self.inner.security_protocol = protocol;
    }

    /// Get the SASL mechanism
    #[getter]
    fn security_sasl_mechanism(&self) -> String {
        self.inner.security_sasl_mechanism.clone()
    }

    /// Set the SASL mechanism
    #[setter]
    fn set_security_sasl_mechanism(&mut self, mechanism: String) {
        self.inner.security_sasl_mechanism = mechanism;
    }

    /// Get the SASL username
    #[getter]
    fn security_sasl_username(&self) -> String {
        self.inner.security_sasl_username.clone()
    }

    /// Set the SASL username
    #[setter]
    fn set_security_sasl_username(&mut self, username: String) {
        self.inner.security_sasl_username = username;
    }

    /// Get the SASL password
    #[getter]
    fn security_sasl_password(&self) -> String {
        self.inner.security_sasl_password.clone()
    }

    /// Set the SASL password
    #[setter]
    fn set_security_sasl_password(&mut self, password: String) {
        self.inner.security_sasl_password = password;
    }

    /// SASL/PLAIN user to act as, which needs a server-side proxy grant.
    /// None or an empty string uses the authenticated user.
    #[getter]
    fn security_sasl_authorization_id(&self) -> Option<String> {
        self.inner.security_sasl_authorization_id.clone()
    }

    #[setter]
    fn set_security_sasl_authorization_id(&mut self, authorization_id: Option<String>) {
        self.inner.security_sasl_authorization_id = authorization_id;
    }

    /// Get the maximum bytes per fetch response for LogScanner
    #[getter]
    fn scanner_log_fetch_max_bytes(&self) -> i32 {
        self.inner.scanner_log_fetch_max_bytes
    }

    /// Set the maximum bytes per fetch response for LogScanner
    #[setter]
    fn set_scanner_log_fetch_max_bytes(&mut self, bytes: i32) {
        self.inner.scanner_log_fetch_max_bytes = bytes;
    }

    /// Get the minimum bytes to accumulate before returning a fetch response
    #[getter]
    fn scanner_log_fetch_min_bytes(&self) -> i32 {
        self.inner.scanner_log_fetch_min_bytes
    }

    /// Set the minimum bytes to accumulate before returning a fetch response
    #[setter]
    fn set_scanner_log_fetch_min_bytes(&mut self, bytes: i32) {
        self.inner.scanner_log_fetch_min_bytes = bytes;
    }

    /// Get the maximum time (ms) the server may wait to satisfy min-bytes
    #[getter]
    fn scanner_log_fetch_wait_max_time_ms(&self) -> i32 {
        self.inner.scanner_log_fetch_wait_max_time_ms
    }

    /// Set the maximum time (ms) the server may wait to satisfy min-bytes
    #[setter]
    fn set_scanner_log_fetch_wait_max_time_ms(&mut self, ms: i32) {
        self.inner.scanner_log_fetch_wait_max_time_ms = ms;
    }

    /// Get the maximum bytes per fetch response per bucket for LogScanner
    #[getter]
    fn scanner_log_fetch_max_bytes_for_bucket(&self) -> i32 {
        self.inner.scanner_log_fetch_max_bytes_for_bucket
    }

    /// Set the maximum bytes per fetch response per bucket for LogScanner
    #[setter]
    fn set_scanner_log_fetch_max_bytes_for_bucket(&mut self, bytes: i32) {
        self.inner.scanner_log_fetch_max_bytes_for_bucket = bytes;
    }

    /// Get whether the CRC of fetched log batches is checked
    #[getter]
    fn scanner_log_check_crc(&self) -> bool {
        self.inner.scanner_log_check_crc
    }

    /// Set whether the CRC of fetched log batches is checked
    #[setter]
    fn set_scanner_log_check_crc(&mut self, enabled: bool) {
        self.inner.scanner_log_check_crc = enabled;
    }

    /// Get the send queue capacity; new lookups wait when it is full.
    /// Each bucket also holds up to this many lookups while waiting for a leader.
    /// Additional lookups for that bucket fail immediately with a buffer exhaustion error
    #[getter]
    fn lookup_queue_size(&self) -> usize {
        self.inner.lookup_queue_size
    }

    /// Set the send queue capacity; new lookups wait when it is full.
    /// Each bucket also holds up to this many lookups while waiting for a leader.
    /// Additional lookups for that bucket fail immediately with a buffer exhaustion error
    #[setter]
    fn set_lookup_queue_size(&mut self, value: usize) {
        self.inner.lookup_queue_size = value;
    }

    /// Get the maximum number of lookups merged into one request
    #[getter]
    fn lookup_max_batch_size(&self) -> usize {
        self.inner.lookup_max_batch_size
    }

    /// Set the maximum number of lookups merged into one request
    #[setter]
    fn set_lookup_max_batch_size(&mut self, value: usize) {
        self.inner.lookup_max_batch_size = value;
    }

    /// Get the maximum time in ms a lookup waits for its batch to fill
    #[getter]
    fn lookup_batch_timeout_ms(&self) -> u64 {
        self.inner.lookup_batch_timeout_ms
    }

    /// Set the maximum time in ms a lookup waits for its batch to fill
    #[setter]
    fn set_lookup_batch_timeout_ms(&mut self, value: u64) {
        self.inner.lookup_batch_timeout_ms = value;
    }

    /// Get the maximum number of unacknowledged lookup requests
    #[getter]
    fn lookup_max_inflight_requests(&self) -> usize {
        self.inner.lookup_max_inflight_requests
    }

    /// Set the maximum number of unacknowledged lookup requests
    #[setter]
    fn set_lookup_max_inflight_requests(&mut self, value: usize) {
        self.inner.lookup_max_inflight_requests = value;
    }

    /// Get the maximum number of lookup retries. Waiting for a bucket's leader is not a retry, so
    /// this is not a lookup timeout
    #[getter]
    fn lookup_max_retries(&self) -> i32 {
        self.inner.lookup_max_retries
    }

    /// Set the maximum number of lookup retries. Waiting for a bucket's leader is not a retry, so
    /// this is not a lookup timeout
    #[setter]
    fn set_lookup_max_retries(&mut self, value: i32) {
        self.inner.lookup_max_retries = value;
    }

    /// Get the base lookup retry backoff in milliseconds, which also spaces out the metadata
    /// refreshes of a bucket without a known leader
    #[getter]
    fn lookup_retry_backoff_ms(&self) -> u64 {
        self.inner.lookup_retry_backoff_ms
    }

    /// Set the base lookup retry backoff in milliseconds, which also spaces out the metadata
    /// refreshes of a bucket without a known leader
    #[setter]
    fn set_lookup_retry_backoff_ms(&mut self, backoff: u64) {
        self.inner.lookup_retry_backoff_ms = backoff;
    }

    /// Get the maximum lookup retry backoff in milliseconds, before jitter, which also caps the
    /// spacing of the metadata refreshes of a bucket without a known leader
    #[getter]
    fn lookup_retry_max_backoff_ms(&self) -> u64 {
        self.inner.lookup_retry_max_backoff_ms
    }

    /// Set the maximum lookup retry backoff in milliseconds, before jitter, which also caps the
    /// spacing of the metadata refreshes of a bucket without a known leader
    #[setter]
    fn set_lookup_retry_max_backoff_ms(&mut self, backoff: u64) {
        self.inner.lookup_retry_max_backoff_ms = backoff;
    }
}

impl Config {
    pub fn get_core_config(&self) -> fcore::config::Config {
        self.inner.clone()
    }
}
