// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Transport-level plumbing shared by the CTA and EOS clients.
//!
//! The central type is [`EndpointConfig`]: it describes *where* to connect
//! (a `http://` or `https://` [`Url`]), *how* to authenticate ([`JwtAuth`], if at all) and
//! which TLS trust material to use. [`EndpointConfig::build_channel`] turns that
//! description into a connected [`Channel`], trying the addresses of the host name in turn, and
//! [`AuthorizationInterceptor`] attaches the bearer token to every outgoing
//! request.

use std::{path::PathBuf, string::FromUtf8Error, time::Duration};

use tonic::{
    metadata::MetadataValue,
    service::Interceptor,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};
use url::Url;

use crate::{
    connect::Connector,
    errors::{Error, validate_scheme},
};

/// How long each address of the host has to accept the connection, by default
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// A JSON Web Token used to authenticate against CTA and EOS.
#[derive(Clone)]
pub struct JwtAuth {
    /// The token as a string
    pub token: String,
}

impl std::fmt::Debug for JwtAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtAuth")
            .field("token", &"[redacted]")
            .finish()
    }
}

impl JwtAuth {
    /// Wraps the raw bytes of a token.
    ///
    /// # Errors
    ///
    /// It can fail if the token is malformed (UTF-8 Error)
    pub fn new(token: Vec<u8>) -> Result<Self, FromUtf8Error> {
        Ok(Self {
            token: String::from_utf8(token)?,
        })
    }
}

/// Everything needed to open an authenticated gRPC channel to a service.
#[derive(Debug, Clone)]
pub struct EndpointConfig {
    /// Service endpoint (`http://` or `https://`)
    pub endpoint: Url,
    /// Credentials presented to the service (only JWT supported for now), or `None` to send no credentials
    pub authentication: Option<JwtAuth>,
    /// Optional PEM bundle with the CA certificates to trust. When unset, the
    /// platform trust store is used.
    pub ca_cert_bundle: Option<PathBuf>,
    /// Optional hostname to validate the server certificate against, for cases
    /// where the connection is made to an address that does not match the
    /// certificate's subject (e.g. a port-forwarded development cluster).
    pub alternative_cta_hostname: Option<String>,
    /// How long each address of the host has to accept the connection before the next one is tried
    connect_timeout: Duration,
    /// Where the warnings about the addresses which cannot be connected to go
    log_warning: fn(&str),
    /// The addresses to connect to instead of those of the host
    #[cfg(test)]
    pub(crate) addresses: Option<Vec<std::net::SocketAddr>>,
}

impl EndpointConfig {
    /// Assembles a configuration from its parts.
    ///
    /// See the field documentation of [`EndpointConfig`] for the meaning of the
    /// optional arguments.
    pub fn new(
        endpoint: Url,
        authentication: impl Into<Option<JwtAuth>>,
        ca_cert_bundle: Option<PathBuf>,
        alternative_cta_hostname: Option<String>,
    ) -> Self {
        Self {
            endpoint,
            authentication: authentication.into(),
            ca_cert_bundle,
            alternative_cta_hostname,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            log_warning: warn_with_log,
            #[cfg(test)]
            addresses: None,
        }
    }

    /// Gives each address of the host `timeout` to accept the connection, instead of [`DEFAULT_CONNECT_TIMEOUT`].
    #[must_use]
    pub fn with_connect_timeout(self, timeout: Duration) -> Self {
        Self {
            connect_timeout: timeout,
            ..self
        }
    }

    /// Sends the warnings about the addresses which cannot be connected to to `warn`, instead of logging them with
    /// [`log`].
    #[must_use]
    pub fn with_warnings_to(self, warn: fn(&str)) -> Self {
        Self {
            log_warning: warn,
            ..self
        }
    }

    /// Connects to [`endpoint`](field@Self::endpoint) and returns the resulting channel.
    ///
    /// The addresses of the host are tried in the order of the resolver, each for the
    /// [connection timeout](Self::with_connect_timeout), and every failure but the last one is a warning. The channel
    /// reconnects the same way when its connection is lost.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnsupportedScheme`] if the endpoint scheme is not one
    /// of `SUPPORTED_SCHEMES`, [`Error::InvalidURI`] if the endpoint cannot
    /// be used as a gRPC URI, [`Error::IO`] if the CA bundle cannot be read and
    /// [`Error::Transport`] if TLS setup or the connection itself fails.
    pub async fn build_channel(&self) -> Result<Channel, Error> {
        let connector = Connector {
            timeout: self.connect_timeout,
            warn: self.log_warning,
            #[cfg(test)]
            addresses: self.addresses.clone(),
        };
        let endpoint = self.endpoint().await?;
        endpoint
            .connect_with_connector(connector)
            .await
            .map_err(Error::Transport)
    }

    /// The endpoint to connect to, with its TLS settings.
    pub(crate) async fn endpoint(&self) -> Result<Endpoint, Error> {
        // Only `http` is plaintext; every other supported scheme gets TLS.
        validate_scheme(&self.endpoint)?;
        let insecure = self.endpoint.scheme() == "http";

        let endpoint = Channel::from_shared(self.endpoint.to_string())
            .map_err(|_| Error::InvalidURI(self.endpoint.clone().into()))?;

        if insecure {
            Ok(endpoint)
        } else {
            let mut tls: ClientTlsConfig = ClientTlsConfig::new();

            if let Some(file_path) = &self.ca_cert_bundle {
                let data = tokio::fs::read(file_path).await.map_err(Error::IO)?;
                tls = tls.ca_certificate(Certificate::from_pem(data));
            } else {
                // the platform trust store is only used when enabled explicitly
                tls = tls.with_enabled_roots();
            }

            if let Some(hostname) = &self.alternative_cta_hostname {
                tls = tls.domain_name(hostname);
            }

            endpoint.tls_config(tls).map_err(Error::Transport)
        }
    }
}

fn warn_with_log(message: &str) {
    log::warn!("{message}");
}

/// A [`tonic`] interceptor that adds `authorization: Bearer <token>` to every
/// request sent through the intercepted service, if it has a token.
#[derive(Clone)]
pub struct AuthorizationInterceptor {
    token: Option<MetadataValue<tonic::metadata::Ascii>>,
}

impl AuthorizationInterceptor {
    /// Pre-renders the authorization header from the given credentials. Without credentials, the requests are sent as
    /// they are.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidMetadata`] if the token cannot be represented as an ASCII
    /// metadata value (for example because it contains a line break).
    pub fn new(auth: impl Into<Option<JwtAuth>>) -> Result<Self, Error> {
        let Some(auth) = auth.into() else {
            return Ok(Self { token: None });
        };
        let mut token: MetadataValue<_> = format!("Bearer {}", auth.token).parse()?;
        // Keeps the credential out of the logs: the value is redacted when formatted for debugging.
        token.set_sensitive(true);

        Ok(Self { token: Some(token) })
    }
}

impl Interceptor for AuthorizationInterceptor {
    fn call(&mut self, mut req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        if let Some(token) = &self.token {
            log::trace!("Adding authorization: {token:#?}");
            req.metadata_mut().insert("authorization", token.clone());
        }
        Ok(req)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interceptor_sends_the_token_but_does_not_print_it() {
        let auth = JwtAuth::new(b"s3cret-token".to_vec()).unwrap();
        let mut interceptor = AuthorizationInterceptor::new(auth).unwrap();

        let request = interceptor.call(tonic::Request::new(())).unwrap();

        let header = request.metadata().get("authorization").unwrap();
        assert_eq!(header.to_str().unwrap(), "Bearer s3cret-token");
        assert!(!format!("{:#?}", interceptor.token).contains("s3cret-token"));
        assert!(!format!("{request:#?}").contains("s3cret-token"));
    }
}
