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

use crate::error::Result as FlussResult;
use crate::proto::{PbProduceLogReqForBucket, ProduceLogResponse};
use crate::rpc::frame::ReadError;

use crate::client::ReadyWriteBatch;
use crate::error::Error;
use crate::rpc::api_key::ApiKey;
use crate::rpc::api_version::ApiVersion;
use crate::rpc::frame::WriteError;
use crate::rpc::message::{ReadType, RequestBody, WriteType};
use crate::{TableId, impl_read_type, impl_write_type, proto};
use bytes::{Buf, BufMut};
use prost::Message;

const HISTORICAL_PRODUCE_LOG_MIN_VERSION: ApiVersion = ApiVersion(1);

pub struct ProduceLogRequest {
    pub(crate) inner_request: proto::ProduceLogRequest,
}

impl ProduceLogRequest {
    pub fn new(
        table_id: TableId,
        ack: i16,
        max_request_timeout_ms: i32,
        ready_batches: &mut [ReadyWriteBatch],
    ) -> FlussResult<Self> {
        let mut request = proto::ProduceLogRequest {
            table_id,
            acks: ack as i32,
            timeout_ms: max_request_timeout_ms,
            ..Default::default()
        };
        for ready_batch in ready_batches {
            request.buckets_req.push(PbProduceLogReqForBucket {
                partition_id: ready_batch.table_bucket.partition_id(),
                bucket_id: ready_batch.table_bucket.bucket_id(),
                records: ready_batch.write_batch.build()?,
                original_partition_name: ready_batch
                    .write_batch
                    .original_partition_name()
                    .map(str::to_string),
                routing_bucket_count: ready_batch.write_batch.routing_bucket_count(),
            })
        }

        Ok(ProduceLogRequest {
            inner_request: request,
        })
    }
}

impl RequestBody for ProduceLogRequest {
    type ResponseBody = ProduceLogResponse;

    const API_KEY: ApiKey = ApiKey::ProduceLog;

    fn check_version(&self, version: ApiVersion) -> Result<(), Error> {
        let has_historical = self
            .inner_request
            .buckets_req
            .iter()
            .any(|req| req.original_partition_name.is_some());
        if has_historical && version < HISTORICAL_PRODUCE_LOG_MIN_VERSION {
            return Err(Error::UnsupportedVersion {
                message: format!(
                    "Historical partition writes require PRODUCE_LOG version {} or newer, but the server negotiated version {}.",
                    HISTORICAL_PRODUCE_LOG_MIN_VERSION.0, version.0
                ),
            });
        }
        Ok(())
    }
}

impl_write_type!(ProduceLogRequest);
impl_read_type!(ProduceLogResponse);

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_request(original_partition_name: Option<&str>) -> ProduceLogRequest {
        ProduceLogRequest {
            inner_request: proto::ProduceLogRequest {
                table_id: 1,
                acks: -1,
                timeout_ms: 1000,
                buckets_req: vec![PbProduceLogReqForBucket {
                    partition_id: Some(10),
                    bucket_id: 0,
                    records: bytes::Bytes::new(),
                    original_partition_name: original_partition_name.map(str::to_string),
                    routing_bucket_count: Some(1),
                }],
            },
        }
    }

    #[test]
    fn historical_produce_log_requires_v1() {
        let normal = sample_request(None);
        assert!(normal.check_version(ApiVersion(0)).is_ok());

        let historical = sample_request(Some("20200101"));
        assert!(matches!(
            historical.check_version(ApiVersion(0)),
            Err(Error::UnsupportedVersion { .. })
        ));
        assert!(historical.check_version(ApiVersion(1)).is_ok());
    }
}
