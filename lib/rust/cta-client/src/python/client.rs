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
    log::LOGGER,
    runtime::{PerProcess, wait},
};
use crate::admin::AdminClient;

/// Where and how to connect, and the connection once established.
pub(crate) struct Connection {
    endpoint: Endpoint,
    kerberos: bool,
    client: PerProcess<AdminClient>,
}

impl Connection {
    /// The connected client.
    pub(crate) async fn client(&self) -> PyResult<AdminClient> {
        let timeout = self.endpoint.timeout();
        self.endpoint
            .client(&self.client, async move |config| {
                let client = if self.kerberos {
                    AdminClient::connect_with_kerberos(&config).await?
                } else {
                    AdminClient::connect(&config).await?
                };
                Ok::<_, crate::admin::AdminError>(client.with_timeout(timeout).with_logger(LOGGER))
            })
            .await
    }
}

/// Client of the admin API of the CTA frontend.
///
/// It authenticates with the JWT token in `jwt_token_file`, or with the Kerberos ticket of the user without such a file.
#[pyclass(name = "AdminClient", module = "cta.sdk._native", frozen)]
pub struct PyAdminClient {
    connection: Arc<Connection>,
}

#[pymethods]
impl PyAdminClient {
    #[new]
    #[pyo3(signature = (endpoint, /, *, jwt_token_file=None, ca_cert_file=None, server_name_override=None, timeout=60.0))]
    fn new(
        endpoint: &str,
        jwt_token_file: Option<PathBuf>,
        ca_cert_file: Option<PathBuf>,
        server_name_override: Option<String>,
        timeout: f64,
    ) -> PyResult<Self> {
        let kerberos = jwt_token_file.is_none();
        let endpoint = Endpoint::new(
            endpoint,
            jwt_token_file,
            ca_cert_file,
            server_name_override,
            timeout,
            "Kerberos",
            backend_error,
        )?;
        Ok(Self {
            connection: Arc::new(Connection {
                endpoint,
                kerberos,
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
