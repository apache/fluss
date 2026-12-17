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

use super::{LoggedCaller, error_response, request_id};
use crate::auth::{Authentication, AuthenticationError, AuthenticationRequest};
use crate::error::GatewayError;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;

pub(super) async fn authenticate(
    State(auth): State<Authentication>,
    mut request: Request,
    next: Next,
) -> Response {
    let mut response = match auth.verify(&AuthenticationRequest::from(&request)).await {
        Ok(principal) => {
            request.headers_mut().remove(header::AUTHORIZATION);
            if let Some(caller) = request.extensions().get::<LoggedCaller>() {
                let _ = caller.set(principal.clone());
            }
            request.extensions_mut().insert(principal);
            next.run(request).await
        }
        Err(error) => error_response(&error.into(), &request_id(&request)),
    };
    if response.status() == StatusCode::UNAUTHORIZED {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static(auth.challenge),
        );
    }
    response
}

impl From<AuthenticationError> for GatewayError {
    fn from(error: AuthenticationError) -> Self {
        match error {
            AuthenticationError::Unauthenticated => Self::unauthenticated("authentication failed"),
            AuthenticationError::Forbidden => Self::unauthorized("access denied"),
            AuthenticationError::ResourceExhausted => {
                Self::resource_exhausted("too many authentication requests")
            }
            AuthenticationError::Unavailable => Self::unavailable("authenticator unavailable"),
            AuthenticationError::Internal => Self::internal("authentication failed internally"),
        }
    }
}
