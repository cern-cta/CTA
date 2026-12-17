// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The standard gRPC health check (`grpc.health.v1`), of one of the servers of a service.

use std::{net::IpAddr, path::PathBuf, time::Duration};

use tonic::{Status, codegen::http::Uri};
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
};
use url::Url;

use crate::{EndpointConfig, Error};

/// Whether the server of `service` at `address` is serving.
///
/// It connects to `address`, on the port of `service`, but presents the name of `service` both to gRPC and for TLS: the
/// servers behind a DNS alias have a certificate for the alias. `timeout` applies to the connection and the answer
/// together. Without `ca_cert_bundle`, the platform trust store is used.
///
/// # Errors
///
/// See [`EndpointConfig::build_channel`]. Returns [`Error::Status`] if the server does not answer the check, with the
/// code `DEADLINE_EXCEEDED` after `timeout`.
pub async fn check_health(
    service: &Url,
    address: IpAddr,
    ca_cert_bundle: Option<PathBuf>,
    timeout: Duration,
) -> Result<bool, Error> {
    let invalid = || Error::InvalidURI(service.to_string());
    let origin: Uri = service.as_str().parse().map_err(|_| invalid())?;
    let name = service.host_str().ok_or_else(invalid)?;
    let mut endpoint = service.clone();
    endpoint.set_ip_host(address).map_err(|()| invalid())?;
    let config = EndpointConfig::new(endpoint, None, ca_cert_bundle, Some(name.to_owned()));

    let check = async {
        let endpoint = config.endpoint().await?.origin(origin);
        let channel = endpoint.connect().await.map_err(Error::Transport)?;
        let response = HealthClient::new(channel)
            .check(HealthCheckRequest::default())
            .await?;
        Ok(response.into_inner().status() == ServingStatus::Serving)
    };
    tokio::time::timeout(timeout, check)
        .await
        .unwrap_or_else(|_| {
            let message = format!("no answer within {timeout:?}");
            Err(Status::deadline_exceeded(message).into())
        })
}
