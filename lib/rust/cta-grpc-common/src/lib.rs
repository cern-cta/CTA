// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

#![forbid(unsafe_code)]

//! Transport-level gRPC plumbing shared by the CTA and EOS clients:
//! endpoint configuration, JWT authentication, TLS and health checks.

mod connect;
mod errors;
mod health;
mod rpc;
pub mod test_utils;

#[cfg(test)]
mod tests;

pub mod utils;

pub use errors::{Error, validate_scheme};
pub use health::check_health;
pub use rpc::{AuthorizationInterceptor, DEFAULT_CONNECT_TIMEOUT, EndpointConfig, JwtAuth};
