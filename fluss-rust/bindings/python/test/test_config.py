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

import pytest

import fluss


def test_remote_log_directory_configuration():
    config = fluss.Config()
    assert config.scanner_io_tmp_dir is None

    config = fluss.Config({"scanner.io.tmpdir": "/tmp/fluss logs"})
    assert config.scanner_io_tmp_dir == "/tmp/fluss logs"
    config.scanner_io_tmp_dir = "/tmp/remote logs"
    assert config.scanner_io_tmp_dir == "/tmp/remote logs"
    config.scanner_io_tmp_dir = None
    assert config.scanner_io_tmp_dir is None


async def test_filesystem_security_token_renewal_backoff_configuration():
    assert fluss.Config().filesystem_security_token_renewal_backoff_ms == 30_000

    key = "filesystem.security-token.renewal-backoff-ms"
    config = fluss.Config({key: "2500"})
    assert config.filesystem_security_token_renewal_backoff_ms == 2500
    with pytest.raises(fluss.FlussError, match="Invalid value '30s'"):
        fluss.Config({key: "30s"})

    config.filesystem_security_token_renewal_backoff_ms = 0
    with pytest.raises(
        fluss.FlussError,
        match="filesystem_security_token_renewal_backoff_ms must be > 0",
    ):
        await fluss.FlussConnection.create(config)


def test_kv_backpressure_configuration():
    config = fluss.Config({"writer.kv-backpressure.max-throttle-ms": "1500"})
    assert config.writer_kv_backpressure_max_throttle_ms == 1500

    config.writer_kv_backpressure_max_throttle_ms = 750
    assert config.writer_kv_backpressure_max_throttle_ms == 750


def test_connection_max_idle_time_configuration():
    assert fluss.Config().connection_max_idle_time_ms == 600000

    config = fluss.Config({"connection.max-idle-time-ms": "60000"})
    assert config.connection_max_idle_time_ms == 60000
    config.connection_max_idle_time_ms = 0
    assert config.connection_max_idle_time_ms == 0


def test_writer_retry_backoff_configuration():
    config = fluss.Config(
        {
            "writer.retry-backoff-ms": "250",
            "writer.retry-max-backoff-ms": "5000",
        }
    )
    assert config.writer_retry_backoff_ms == 250
    assert config.writer_retry_max_backoff_ms == 5000

    config.writer_retry_backoff_ms = 100
    config.writer_retry_max_backoff_ms = 1000
    assert config.writer_retry_backoff_ms == 100
    assert config.writer_retry_max_backoff_ms == 1000


def test_writer_dynamic_create_partition_configuration():
    assert fluss.Config().writer_dynamic_create_partition_enabled is True

    config = fluss.Config({"writer.dynamic-create-partition.enabled": "false"})
    assert config.writer_dynamic_create_partition_enabled is False
    config.writer_dynamic_create_partition_enabled = True
    assert config.writer_dynamic_create_partition_enabled is True

    with pytest.raises(fluss.FlussError, match="expected 'true' or 'false'"):
        fluss.Config({"writer.dynamic-create-partition.enabled": "yes"})


def test_writer_recover_on_out_of_order_sequence_configuration():
    assert fluss.Config().writer_recover_on_out_of_order_sequence is False

    config = fluss.Config({"writer.recover-on-out-of-order-sequence": "true"})
    assert config.writer_recover_on_out_of_order_sequence is True
    config.writer_recover_on_out_of_order_sequence = False
    assert config.writer_recover_on_out_of_order_sequence is False

    with pytest.raises(fluss.FlussError, match="expected 'true' or 'false'"):
        fluss.Config({"writer.recover-on-out-of-order-sequence": "yes"})


def test_scanner_log_check_crc_configuration():
    assert fluss.Config().scanner_log_check_crc is True

    config = fluss.Config({"scanner.log.check-crc": "false"})
    assert config.scanner_log_check_crc is False
    config.scanner_log_check_crc = True
    assert config.scanner_log_check_crc is True

    with pytest.raises(fluss.FlussError, match="expected 'true' or 'false'"):
        fluss.Config({"scanner.log.check-crc": "yes"})


def test_lookup_configuration():
    config = fluss.Config(
        {
            "lookup.queue-size": "1024",
            "lookup.max-batch-size": "64",
            "lookup.batch-timeout-ms": "5",
            "lookup.max-inflight-requests": "16",
            "lookup.max-retries": "3",
            "lookup.retry-backoff-ms": "250",
            "lookup.retry-max-backoff-ms": "5000",
        }
    )
    assert config.lookup_queue_size == 1024
    assert config.lookup_max_batch_size == 64
    assert config.lookup_batch_timeout_ms == 5
    assert config.lookup_max_inflight_requests == 16
    assert config.lookup_max_retries == 3
    assert config.lookup_retry_backoff_ms == 250
    assert config.lookup_retry_max_backoff_ms == 5000

    config.lookup_batch_timeout_ms = 1
    assert config.lookup_batch_timeout_ms == 1

    config.lookup_retry_backoff_ms = 0
    config.lookup_retry_max_backoff_ms = 1000
    assert config.lookup_retry_backoff_ms == 0
    assert config.lookup_retry_max_backoff_ms == 1000

    with pytest.raises(fluss.FlussError, match="Invalid value 'soon'"):
        fluss.Config({"lookup.batch-timeout-ms": "soon"})


def test_sasl_authorization_id_configuration():
    assert fluss.Config().security_sasl_authorization_id is None

    config = fluss.Config({"security.sasl.authorization-id": "alice"})
    assert config.security_sasl_authorization_id == "alice"
    config.security_sasl_authorization_id = ""
    assert config.security_sasl_authorization_id == ""
    config.security_sasl_authorization_id = None
    assert config.security_sasl_authorization_id is None


async def test_sasl_authorization_id_is_validated_on_connect():
    config = fluss.Config(
        {
            "security.protocol": "sasl",
            "security.sasl.username": "gateway",
            "security.sasl.password": "gateway-secret",
            "security.sasl.authorization-id": "ali\0ce",
        }
    )
    with pytest.raises(
        fluss.FlussError,
        match="security_sasl_authorization_id must not contain NUL bytes",
    ):
        await fluss.FlussConnection.create(config)


def test_storage_backpressure_error_is_retriable():
    assert fluss.ErrorCode.STORAGE_BACKPRESSURE_EXCEPTION == 72
    assert fluss.ErrorCode.INVALID_BUCKET_ROUTING == 74
    error = fluss.FlussError("backpressure", 72)
    assert error.is_retriable
