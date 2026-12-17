// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Converting the errors of `cta-client` into the exceptions of `cta.sdk.exceptions`.

use std::{error::Error, fmt::Write};

use cta_grpc_common::Error as RpcError;
use pyo3::{
    prelude::*,
    sync::PyOnceLock,
    types::{PyDict, PyType},
};
use tonic::Status;

use crate::{admin::AdminError, workflow::WorkflowError};

/// An exception class of `cta.sdk.exceptions`
struct Exception {
    name: &'static str,
    class: PyOnceLock<Py<PyType>>,
}

impl Exception {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            class: PyOnceLock::new(),
        }
    }

    fn get<'py>(&self, py: Python<'py>) -> PyResult<&Bound<'py, PyType>> {
        self.class.import(py, "cta.sdk.exceptions", self.name)
    }
}

static USER_ERROR: Exception = Exception::new("UserError");
static NOT_FOUND: Exception = Exception::new("ResourceNotFoundError");
static CONFLICT: Exception = Exception::new("ResourceConflictError");
static BACKEND_ERROR: Exception = Exception::new("BackendError");
static WORKFLOW_CONFIG_ERROR: Exception = Exception::new("WorkflowConfigError");
static WORKFLOW_RPC_ERROR: Exception = Exception::new("WorkflowRpcError");

/// The Python exception of an error of the admin API.
pub(crate) fn admin_error(error: &AdminError) -> PyErr {
    Python::attach(|py| exception(py, error).map_or_else(|error| error, PyErr::from_value))
}

fn exception<'py>(py: Python<'py>, error: &AdminError) -> PyResult<Bound<'py, PyAny>> {
    match error {
        AdminError::NotFound { resource, id } => NOT_FOUND.get(py)?.call1((*resource, id)),
        AdminError::MoreThanOne {
            resource,
            id,
            count,
        } => CONFLICT.get(py)?.call1((*resource, id, *count)),
        AdminError::User(status) => USER_ERROR
            .get(py)?
            .call((status.message(),), Some(&grpc_status(py, Some(status))?)),
        _ => BACKEND_ERROR
            .get(py)?
            .call((describe(error),), Some(&grpc_status(py, error.status())?)),
    }
}

/// The Python exception of an error of the workflow API.
pub(crate) fn workflow_error(error: &WorkflowError) -> PyErr {
    Python::attach(|py| {
        let exception = || match error {
            WorkflowError::InvalidEvent(_) => {
                WORKFLOW_CONFIG_ERROR.get(py)?.call1((describe(error),))
            }
            _ => WORKFLOW_RPC_ERROR
                .get(py)?
                .call((describe(error),), Some(&grpc_status(py, error.status())?)),
        };
        exception().map_or_else(|error| error, PyErr::from_value)
    })
}

/// The [`BackendError`](BACKEND_ERROR) of a call which is not a command.
pub(crate) fn rpc_error(error: &RpcError) -> PyErr {
    let status = match error {
        RpcError::Status(status) => Some(status),
        _ => None,
    };
    Python::attach(|py| {
        let exception = || {
            BACKEND_ERROR
                .get(py)?
                .call((describe(error),), Some(&grpc_status(py, status)?))
        };
        exception().map_or_else(|error| error, PyErr::from_value)
    })
}

/// A [`BackendError`](BACKEND_ERROR) which does not come from a command.
pub(crate) fn backend_error(message: &str) -> PyErr {
    with_message(&BACKEND_ERROR, message)
}

/// A [`WorkflowRpcError`](WORKFLOW_RPC_ERROR) which does not come from a call.
pub(crate) fn workflow_rpc_error(message: &str) -> PyErr {
    with_message(&WORKFLOW_RPC_ERROR, message)
}

fn with_message(exception: &Exception, message: &str) -> PyErr {
    Python::attach(|py| {
        exception
            .get(py)
            .and_then(|class| class.call1((message,)))
            .map_or_else(|error| error, PyErr::from_value)
    })
}

/// The `grpc_status` argument of the exceptions: the name of the status in the gRPC specification (`UNAVAILABLE`).
fn grpc_status<'py>(py: Python<'py>, status: Option<&Status>) -> PyResult<Bound<'py, PyDict>> {
    let kwargs = PyDict::new(py);
    let name = status.map(|status| screaming_snake_case(&format!("{:?}", status.code())));
    kwargs.set_item("grpc_status", name)?;
    Ok(kwargs)
}

/// `DeadlineExceeded` as `DEADLINE_EXCEEDED`
fn screaming_snake_case(name: &str) -> String {
    let mut result = String::new();
    for c in name.chars() {
        if c.is_uppercase() && !result.is_empty() {
            result.push('_');
        }
        result.push(c.to_ascii_uppercase());
    }
    result
}

/// The message of `error` followed by its causes: the transport errors only say what went wrong in their sources.
pub(crate) fn describe(error: &dyn Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_message = cause.to_string();
        // many errors already include the message of their source
        if !message.contains(&cause_message) {
            let _ = write!(message, ": {cause_message}");
        }
        source = cause.source();
    }
    message
}
