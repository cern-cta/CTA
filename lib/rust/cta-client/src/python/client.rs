// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The client of the admin API

use std::{path::PathBuf, sync::Arc, time::Duration};

use cta_grpc_common::{EndpointConfig, JwtAuth, validate_scheme};
use cta_model::{
    admin::{CtaVersion, PyCtaVersion},
    python::PyField,
};
use pyo3::{exceptions::PyValueError, prelude::*};
use url::Url;

use super::{
    error::{admin_error, backend_error, describe},
    runtime::{PerProcess, wait},
};
use crate::admin::AdminClient;

/// Where and how to connect, and the connection once established.
///
/// The connection is opened by the first command: creating a client neither reads a file nor uses the network.
pub(crate) struct Connection {
    endpoint: Url,
    jwt_token_file: PathBuf,
    ca_cert_file: Option<PathBuf>,
    server_name_override: Option<String>,
    timeout: Duration,
    client: PerProcess<AdminClient>,
}

impl Connection {
    /// The connected client.
    pub(crate) async fn client(&self) -> PyResult<AdminClient> {
        if let Some(client) = self.client.get() {
            return Ok(client);
        }
        let client = tokio::time::timeout(self.timeout, self.connect())
            .await
            .unwrap_or_else(|_| {
                Err(backend_error(&format!(
                    "cannot connect to {} within {:?}",
                    self.endpoint, self.timeout
                )))
            })?;
        Ok(self.client.get_or_set(client))
    }

    async fn connect(&self) -> PyResult<AdminClient> {
        let path = self.jwt_token_file.display();
        let token = tokio::fs::read(&self.jwt_token_file)
            .await
            .map_err(|e| backend_error(&format!("cannot read the JWT token file {path}: {e}")))?;
        let token = JwtAuth::new(token.trim_ascii().to_vec())
            .map_err(|e| backend_error(&format!("invalid JWT token file {path}: {e}")))?;
        let config = EndpointConfig::new(
            self.endpoint.clone(),
            token,
            self.ca_cert_file.clone(),
            self.server_name_override.clone(),
        );
        let client = AdminClient::connect(&config).await.map_err(|e| {
            backend_error(&format!(
                "cannot connect to {}: {}",
                self.endpoint,
                describe(&e)
            ))
        })?;
        Ok(client.with_timeout(self.timeout))
    }
}

/// Client of the admin API of the CTA frontend.
#[pyclass(name = "AdminClient", module = "cta.sdk._native", frozen)]
pub struct PyAdminClient {
    connection: Arc<Connection>,
}

#[pymethods]
impl PyAdminClient {
    #[new]
    #[pyo3(signature = (endpoint, /, *, jwt_token_file, ca_cert_file=None, server_name_override=None, timeout=60.0))]
    fn new(
        endpoint: &str,
        jwt_token_file: PathBuf,
        ca_cert_file: Option<PathBuf>,
        server_name_override: Option<String>,
        timeout: f64,
    ) -> PyResult<Self> {
        let invalid = |reason: String| {
            PyValueError::new_err(format!("Invalid admin API endpoint {endpoint:?}: {reason}"))
        };
        let url = Url::parse(endpoint).map_err(|e| invalid(e.to_string()))?;
        validate_scheme(&url).map_err(|e| invalid(e.to_string()))?;
        let timeout = Duration::try_from_secs_f64(timeout)
            .ok()
            .filter(|timeout| !timeout.is_zero())
            .ok_or_else(|| {
                PyValueError::new_err(format!(
                    "Invalid timeout, not a positive number of seconds: {timeout}"
                ))
            })?;
        Ok(Self {
            connection: Arc::new(Connection {
                endpoint: url,
                jwt_token_file,
                ca_cert_file,
                server_name_override,
                timeout,
                client: PerProcess::new(),
            }),
        })
    }

    /// Return the versions of this client and of the frontend.
    fn version(&self, py: Python<'_>) -> PyResult<Py<PyCtaVersion>> {
        let version: CtaVersion = wait(py, async {
            let client = self.connection.client().await?;
            client.version().await.map_err(|e| admin_error(&e))
        })?;
        version.store(py)
    }
}

impl PyAdminClient {
    pub(crate) fn connection(&self) -> Arc<Connection> {
        self.connection.clone()
    }
}
