// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The connections of the clients

use std::{error::Error, path::PathBuf, time::Duration};

use cta_grpc_common::{EndpointConfig, JwtAuth, validate_scheme};
use pyo3::{exceptions::PyValueError, prelude::*};
use url::Url;

use super::{
    error::describe,
    log::{connection_warning, debug, debug_enabled, warning},
    runtime::PerProcess,
};

/// Where and how to connect.
///
/// Creating it neither reads a file nor uses the network: the connection is opened by the first call.
pub(crate) struct Endpoint {
    url: Url,
    jwt_token_file: Option<PathBuf>,
    ca_cert_file: Option<PathBuf>,
    server_name_override: Option<String>,
    timeout: Duration,
    /// How the client authenticates when there is no token file
    without_token: &'static str,
    /// Makes the exception of a failed connection
    error: fn(&str) -> PyErr,
}

impl Endpoint {
    /// Fails with a `ValueError` if the URL or the timeout is invalid.
    pub(crate) fn new(
        url: &str,
        jwt_token_file: Option<PathBuf>,
        ca_cert_file: Option<PathBuf>,
        server_name_override: Option<String>,
        timeout: f64,
        without_token: &'static str,
        error: fn(&str) -> PyErr,
    ) -> PyResult<Self> {
        Ok(Self {
            url: parse_url(url)?,
            jwt_token_file,
            ca_cert_file,
            server_name_override,
            timeout: parse_timeout(timeout)?,
            without_token,
            error,
        })
    }

    /// The timeout of the connection and of the calls.
    pub(crate) fn timeout(&self) -> Duration {
        self.timeout
    }

    /// The client kept in `slot`, connected with `connect` if there is none.
    pub(crate) async fn client<T: Clone, E: Error + 'static, F: Future<Output = Result<T, E>>>(
        &self,
        slot: &PerProcess<T>,
        connect: impl FnOnce(EndpointConfig) -> F,
    ) -> PyResult<T> {
        if let Some(client) = slot.get() {
            return Ok(client);
        }
        if debug_enabled() {
            debug(&self.description());
        }
        let open = async {
            let config = EndpointConfig::new(
                self.url.clone(),
                self.token().await?,
                self.ca_cert_file.clone(),
                self.server_name_override.clone(),
            )
            .with_warnings_to(connection_warning);
            connect(config).await.map_err(|e| {
                (self.error)(&format!("cannot connect to {}: {}", self.url, describe(&e)))
            })
        };
        let client = tokio::time::timeout(self.timeout, open)
            .await
            .unwrap_or_else(|_| {
                Err((self.error)(&format!(
                    "cannot connect to {} within {:?}",
                    self.url, self.timeout
                )))
            })?;
        Ok(slot.get_or_set(client))
    }

    /// What is about to be connected to, and how. The token itself is never logged.
    fn description(&self) -> String {
        let authentication = self.jwt_token_file.as_ref().map_or_else(
            || self.without_token.to_owned(),
            |file| format!("JWT token from {}", file.display()),
        );
        let ca = self.ca_cert_file.as_ref().map_or_else(
            || "those of the system".to_owned(),
            |file| file.display().to_string(),
        );
        let name = self.server_name_override.as_deref().unwrap_or("none");
        format!(
            "Connecting to {} [authentication: {authentication}, CA certificates: {ca}, server name override: {name}]",
            self.url
        )
    }

    /// The token to authenticate with, if any.
    async fn token(&self) -> PyResult<Option<JwtAuth>> {
        let Some(file) = &self.jwt_token_file else {
            return Ok(None);
        };
        let path = file.display();
        let token = tokio::fs::read(file)
            .await
            .map_err(|e| (self.error)(&format!("cannot read the JWT token file {path}: {e}")))?;
        let token = token.trim_ascii();
        if token.is_empty() {
            warning(&format!(
                "The JWT token file {path} is empty: connecting without authentication"
            ))?;
            return Ok(None);
        }
        JwtAuth::new(token.to_vec())
            .map(Some)
            .map_err(|e| (self.error)(&format!("invalid JWT token file {path}: {e}")))
    }
}

/// Fails with a `ValueError` if the clients cannot connect to `url`.
pub(crate) fn parse_url(url: &str) -> PyResult<Url> {
    let invalid =
        |reason: String| PyValueError::new_err(format!("Invalid endpoint {url:?}: {reason}"));
    let parsed = Url::parse(url).map_err(|e| invalid(e.to_string()))?;
    validate_scheme(&parsed).map_err(|e| invalid(e.to_string()))?;
    Ok(parsed)
}

/// Fails with a `ValueError` if `seconds` is not a positive duration.
pub(crate) fn parse_timeout(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .ok()
        .filter(|timeout| !timeout.is_zero())
        .ok_or_else(|| {
            PyValueError::new_err(format!(
                "Invalid timeout, not a positive number of seconds: {seconds}"
            ))
        })
}
