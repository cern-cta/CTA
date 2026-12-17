// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The health check of a server

use std::{net::IpAddr, path::PathBuf};

use cta_grpc_common::Error;
use pyo3::prelude::*;

use super::{
    endpoint::{parse_timeout, parse_url},
    error::rpc_error,
    runtime::wait,
};

/// Return whether the server of `service` at `address` is serving, according to the standard gRPC health check.
///
/// `service` is the URL of the service, and `address` the IP address of one of its servers. The check connects to the
/// address, but presents the name of the service, which is the one in the certificate of the server. The timeout is in
/// seconds, for the connection and the answer together.
///
/// # Errors
///
/// A server which cannot be reached or does not answer raises a `BackendError`, and an invalid URL or timeout a
/// `ValueError`.
#[pyfunction]
#[pyo3(signature = (service, address, /, *, ca_cert_file=None, timeout=3.0))]
pub fn check_health(
    py: Python<'_>,
    service: &str,
    address: IpAddr,
    ca_cert_file: Option<PathBuf>,
    timeout: f64,
) -> PyResult<bool> {
    let service = parse_url(service)?;
    let timeout = parse_timeout(timeout)?;
    wait(py, async {
        cta_grpc_common::check_health(&service, address, ca_cert_file, timeout)
            .await
            .map_err(|e: Error| rpc_error(&e))
    })
}
