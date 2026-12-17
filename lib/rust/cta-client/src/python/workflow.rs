// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The client of the workflow API

use std::{path::PathBuf, time::Instant};

use cta_model::{
    events::{Archive, CancelRetrieve, Create, Delete, Retrieve},
    python::PyField,
};
use pyo3::{exceptions::PyTypeError, prelude::*};

use super::{
    endpoint::Endpoint,
    error::{workflow_error, workflow_rpc_error},
    log::{debug, debug_enabled},
    runtime::{PerProcess, wait},
};
use crate::workflow::{WorkflowClient, WorkflowError, WorkflowEvent, WorkflowRequest};

/// Client of the workflow API of the CTA frontend, sending the events of a disk instance.
///
/// The connection is opened by the first event sent.
#[pyclass(name = "WorkflowClient", module = "cta.sdk.workflow", frozen)]
pub struct PyWorkflowClient {
    endpoint: Endpoint,
    disk_instance: String,
    client: PerProcess<WorkflowClient>,
}

#[pymethods]
impl PyWorkflowClient {
    #[new]
    #[pyo3(signature = (
        endpoint, /, *, disk_instance, jwt_token_file=None, ca_cert_file=None, server_name_override=None, timeout=30.0
    ))]
    fn new(
        endpoint: &str,
        disk_instance: String,
        jwt_token_file: Option<PathBuf>,
        ca_cert_file: Option<PathBuf>,
        server_name_override: Option<String>,
        timeout: f64,
    ) -> PyResult<Self> {
        let endpoint = Endpoint::new(
            endpoint,
            jwt_token_file,
            ca_cert_file,
            server_name_override,
            timeout,
            "none",
            workflow_rpc_error,
        )?;
        Ok(Self {
            endpoint,
            disk_instance,
            client: PerProcess::new(),
        })
    }

    /// Return the request which would be sent for `event`, without sending it.
    ///
    /// The request is in the JSON form of its protobuf message: names in lowerCamelCase, 64-bit integers as strings
    /// and bytes in Base64. The fields which are not set have their default value, or are missing if they are messages.
    #[pyo3(signature = (event, /))]
    fn request<'py>(&self, event: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        to_python(event.py(), self.encode(event)?.to_json())
    }

    /// Send `event`, and return the response in the same form as `request`.
    ///
    /// The response has the attributes to set on the file, such as `archiveFileId` for a `Create` or
    /// `requestObjectstoreId` for a `Retrieve`.
    #[pyo3(signature = (event, /))]
    fn send<'py>(&self, event: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        let py = event.py();
        let request = self.encode(event)?;
        let reply = wait(py, async {
            let client = self.client().await?;
            let log = debug_enabled();
            if log && let Ok(request) = request.to_json() {
                debug(&format!("Sending workflow event: {request}"));
            }
            let start = Instant::now();
            let result = client.submit(request).await;
            if log {
                let outcome = match &result {
                    Ok(reply) => reply
                        .response_json()
                        .map_or_else(|e| e.to_string(), |response| response.to_string()),
                    Err(error) => error.to_string(),
                };
                debug(&format!(
                    "Workflow event ended after {:.3?}: {outcome}",
                    start.elapsed()
                ));
            }
            result.map_err(|e| workflow_error(&e))
        })?;
        to_python(py, reply.response_json())
    }
}

impl PyWorkflowClient {
    async fn client(&self) -> PyResult<WorkflowClient> {
        let timeout = self.endpoint.timeout();
        self.endpoint
            .client(&self.client, async move |config| {
                let client = WorkflowClient::connect(&config, &self.disk_instance).await?;
                Ok::<_, WorkflowError>(client.with_timeout(Some(timeout)))
            })
            .await
    }

    /// The request of a Python event.
    fn encode(&self, event: &Bound<'_, PyAny>) -> PyResult<WorkflowRequest> {
        let encoders = [
            encode::<Create>,
            encode::<Archive>,
            encode::<Retrieve>,
            encode::<CancelRetrieve>,
            encode::<Delete>,
        ];
        for encoder in encoders {
            if let Some(request) = encoder(event, &self.disk_instance)? {
                return Ok(request);
            }
        }
        Err(PyTypeError::new_err(format!(
            "expected a workflow event, not {}",
            event.get_type().name()?
        )))
    }
}

/// The request of `event` if it is an `E`.
fn encode<E: WorkflowEvent + PyField>(
    event: &Bound<'_, PyAny>,
    disk_instance: &str,
) -> PyResult<Option<WorkflowRequest>> {
    if !event.is_instance(&E::hint(event.py())?)? {
        return Ok(None);
    }
    WorkflowRequest::new(&E::load(event)?, disk_instance)
        .map(Some)
        .map_err(|e| workflow_error(&e.into()))
}

/// The dictionary of a message in its JSON form.
fn to_python(
    py: Python<'_>,
    message: Result<serde_json::Value, serde_json::Error>,
) -> PyResult<Bound<'_, PyAny>> {
    let message = message.map_err(|e| workflow_rpc_error(&e.to_string()))?;
    py.import("json")?
        .call_method1("loads", (message.to_string(),))
}
