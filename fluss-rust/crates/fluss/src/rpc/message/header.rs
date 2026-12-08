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

use crate::proto::ErrorResponse;
use crate::rpc::api_key::ApiKey;
use crate::rpc::api_version::ApiVersion;
use crate::rpc::frame::{ReadError, WriteError};
use crate::rpc::message::{ReadType, WriteType};
use bytes::{Buf, BufMut};
use prost::Message;
use std::io;

pub(crate) const REQUEST_HEADER_LENGTH: usize = 8;
const SUCCESS_RESPONSE: u8 = 0;
#[allow(dead_code)]
const ERROR_RESPONSE: u8 = 1;
const SERVER_FAILURE: u8 = 2;

#[derive(Debug, PartialEq, Eq)]
pub struct RequestHeader {
    /// The API key of this request.
    pub request_api_key: ApiKey,

    pub request_api_version: ApiVersion,

    pub request_id: i32,

    pub client_id: Option<String>,
}

impl<W> WriteType<W> for RequestHeader
where
    W: BufMut,
{
    fn write(&self, writer: &mut W) -> Result<(), WriteError> {
        writer.put_i16(self.request_api_key.into());
        writer.put_i16(self.request_api_version.0);
        writer.put_i32(self.request_id);
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
pub struct ResponseHeader {
    pub request_id: i32,
    pub error_response: Option<ErrorResponse>,
}

/// A frame from the server: the response to one request, or a `SERVER_FAILURE`. The server sends
/// a `SERVER_FAILURE` without a request id when the whole connection fails, for example a
/// plaintext client on a TLS listener, and then closes the connection.
#[derive(Debug, PartialEq)]
pub(crate) enum ResponseFrame {
    Response(ResponseHeader),
    ServerFailure(ErrorResponse),
}

impl<R> ReadType<R> for ResponseFrame
where
    R: Buf,
{
    fn read(reader: &mut R) -> Result<Self, ReadError> {
        let resp_type = reader.try_get_u8().map_err(io::Error::from)?;
        if resp_type == SERVER_FAILURE {
            return Ok(Self::ServerFailure(ErrorResponse::decode(reader)?));
        }
        let request_id = reader.try_get_i32().map_err(io::Error::from)?;
        let error_response = if resp_type == SUCCESS_RESPONSE {
            None
        } else {
            Some(ErrorResponse::decode(reader)?)
        };
        Ok(Self::Response(ResponseHeader {
            request_id,
            error_response,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::fluss_api_error::FlussError;

    fn read(frame: &[u8]) -> Result<ResponseFrame, ReadError> {
        ResponseFrame::read(&mut &frame[..])
    }

    fn error_response() -> ErrorResponse {
        ErrorResponse {
            error_code: FlussError::AuthenticateException.code(),
            error_message: Some("requires TLS".to_string()),
        }
    }

    #[test]
    fn reads_response_to_request() {
        let mut frame = vec![SUCCESS_RESPONSE];
        frame.extend_from_slice(&7i32.to_be_bytes());
        frame.push(0xff);
        let mut reader = &frame[..];
        assert_eq!(
            ResponseFrame::read(&mut reader).unwrap(),
            ResponseFrame::Response(ResponseHeader {
                request_id: 7,
                error_response: None,
            })
        );
        assert_eq!(reader, [0xff], "the body stays unread");

        let mut frame = vec![ERROR_RESPONSE];
        frame.extend_from_slice(&7i32.to_be_bytes());
        frame.extend_from_slice(&error_response().encode_to_vec());
        assert_eq!(
            read(&frame).unwrap(),
            ResponseFrame::Response(ResponseHeader {
                request_id: 7,
                error_response: Some(error_response()),
            })
        );
    }

    #[test]
    fn reads_server_failure_without_request_id() {
        let mut frame = vec![SERVER_FAILURE];
        frame.extend_from_slice(&error_response().encode_to_vec());
        assert_eq!(
            read(&frame).unwrap(),
            ResponseFrame::ServerFailure(error_response())
        );
    }

    #[test]
    fn short_frame_is_an_error() {
        assert!(matches!(read(&[]), Err(ReadError::IO(_))));
        assert!(matches!(
            read(&[SUCCESS_RESPONSE, 0, 0]),
            Err(ReadError::IO(_))
        ));
    }
}
