// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The client of the admin API

use std::{path::PathBuf, sync::Arc};

use cta_model::{
    admin::{CtaVersion, PyCtaVersion},
    python::PyField,
};
use pyo3::prelude::*;

use super::{
    endpoint::Endpoint,
    error::{admin_error, backend_error},
    runtime::{PerProcess, wait},
};
use crate::admin::AdminClient;

/// Where and how to connect, and the connection once established.
pub(crate) struct Connection {
    endpoint: Endpoint,
    client: PerProcess<AdminClient>,
}

impl Connection {
    /// The connected client.
    pub(crate) async fn client(&self) -> PyResult<AdminClient> {
        let timeout = self.endpoint.timeout();
        self.endpoint
            .client(&self.client, async move |config| {
                Ok::<_, crate::admin::AdminError>(
                    AdminClient::connect(&config).await?.with_timeout(timeout),
                )
            })
            .await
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
        let endpoint = Endpoint::new(
            endpoint,
            Some(jwt_token_file),
            ca_cert_file,
            server_name_override,
            timeout,
            backend_error,
        )?;
        Ok(Self {
            connection: Arc::new(Connection {
                endpoint,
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
