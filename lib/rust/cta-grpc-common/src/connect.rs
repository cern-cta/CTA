// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The TCP connections of the channels: the addresses of the host name are tried in turn, so that a service behind a
//! DNS alias stays reachable while one of its servers is down.

use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tonic::codegen::http::Uri;
use tower_service::Service;

/// Connects to the host of a URI, trying its addresses in the order of the resolver.
#[derive(Clone)]
pub(crate) struct Connector {
    /// How long each address has to accept the connection
    pub(crate) timeout: Duration,
    /// Where the failures of the addresses before the last one go
    pub(crate) warn: fn(&str),
    /// The addresses to use instead of those of the resolver
    #[cfg(test)]
    pub(crate) addresses: Option<Vec<SocketAddr>>,
}

impl Service<Uri> for Connector {
    type Response = TokioIo<TcpStream>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let connector = self.clone();
        Box::pin(async move {
            let (host, port) = host_and_port(&uri)?;
            let addresses = connector.resolve(host, port).await?;
            connector.connect(host, &addresses).await.map(TokioIo::new)
        })
    }
}

impl Connector {
    /// The addresses of `host`, in the order of the resolver.
    async fn resolve(&self, host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
        // tests: take the predefined addresses instead of resolving the host name
        #[cfg(test)]
        if let Some(addresses) = &self.addresses {
            return Ok(addresses.clone());
        }
        Ok(tokio::net::lookup_host((host, port)).await?.collect())
    }

    /// The connection to the first of `addresses` of `host` that accepts it.
    ///
    /// The error of the last address is returned if none does.
    pub(crate) async fn connect(
        &self,
        host: &str,
        addresses: &[SocketAddr],
    ) -> io::Result<TcpStream> {
        let mut addresses = addresses.iter().peekable();
        let mut error = io::Error::new(io::ErrorKind::NotFound, format!("{host} has no address"));
        while let Some(address) = addresses.next() {
            let attempt = tokio::time::timeout(self.timeout, TcpStream::connect(address))
                .await
                .unwrap_or_else(|_| {
                    let message = format!("no answer within {:?}", self.timeout);
                    Err(io::Error::new(io::ErrorKind::TimedOut, message))
                });
            match attempt {
                Ok(stream) => {
                    // as the connector of tonic does: gRPC messages are not delayed to fill the packets
                    stream.set_nodelay(true)?;
                    return Ok(stream);
                }
                Err(e) => {
                    if let Some(next) = addresses.peek() {
                        (self.warn)(&format!(
                            "Cannot connect to {host} at {address} ({e}): trying {next}"
                        ));
                    }
                    error = io::Error::new(e.kind(), format!("cannot connect to {address}: {e}"));
                }
            }
        }
        Err(error)
    }
}

/// Get the host to resolve and the port, from the URI given by tonic.
fn host_and_port(uri: &Uri) -> io::Result<(&str, u16)> {
    let host = uri
        .host()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, format!("no host in {uri}")))?;
    // we could have an IPv6 address, in brackets
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    let port = uri
        .port_u16()
        .unwrap_or(if uri.scheme_str() == Some("https") {
            443
        } else {
            80
        });
    Ok((host, port))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use tokio::net::{TcpListener, TcpSocket};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;
    use tonic_health::pb::{
        HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
    };
    use url::Url;

    use super::*;
    use crate::EndpointConfig;

    static WARNINGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

    fn record(message: &str) {
        WARNINGS.lock().unwrap().push(message.to_owned());
    }

    /// The warnings of the connector, which records the ones about `addresses` only: the tests run concurrently.
    fn warnings_about(addresses: &[SocketAddr]) -> Vec<String> {
        let first = addresses[0].to_string();
        WARNINGS
            .lock()
            .unwrap()
            .iter()
            .filter(|w| w.contains(&first))
            .cloned()
            .collect()
    }

    const CONNECTOR: Connector = Connector {
        timeout: Duration::from_millis(200),
        warn: record,
        addresses: None,
    };

    /// An address which refuses the connections: a port that was just released.
    async fn refusing() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    }

    /// An address which does not answer, as a server that is down: a listener whose queue of connections is full.
    /// The listener and the connection filling its queue must be kept.
    async fn silent() -> (SocketAddr, TcpListener, TcpStream) {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(0).unwrap();
        let address = listener.local_addr().unwrap();
        let filling = TcpStream::connect(address).await.unwrap();
        (address, listener, filling)
    }

    #[tokio::test]
    async fn tries_the_next_address_after_a_refusal() {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addresses = [refusing().await, server.local_addr().unwrap()];

        let stream = CONNECTOR.connect("frontend", &addresses).await.unwrap();

        assert_eq!(stream.peer_addr().unwrap(), addresses[1]);
        let warnings = warnings_about(&addresses);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        let expected = format!("Cannot connect to frontend at {} (", addresses[0]);
        assert!(warnings[0].starts_with(&expected), "{warnings:?}");
        assert!(
            warnings[0].ends_with(&format!("): trying {}", addresses[1])),
            "{warnings:?}"
        );
    }

    #[tokio::test]
    async fn tries_the_next_address_after_a_timeout() {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (address, _listener, _filling) = silent().await;
        let addresses = [address, server.local_addr().unwrap()];

        let stream = CONNECTOR.connect("frontend", &addresses).await.unwrap();

        assert_eq!(stream.peer_addr().unwrap(), addresses[1]);
        assert_eq!(
            warnings_about(&addresses),
            [format!(
                "Cannot connect to frontend at {} (no answer within 200ms): trying {}",
                addresses[0], addresses[1]
            )]
        );
    }

    #[tokio::test]
    async fn channel_tries_the_next_address_of_the_host() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = listener.local_addr().unwrap();
        let (_reporter, health) = tonic_health::server::health_reporter();
        tokio::spawn(
            Server::builder()
                .add_service(health)
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let (address, _listener, _filling) = silent().await;
        let addresses = vec![address, server];
        let url = Url::parse(&format!("http://frontend.example.org:{}", server.port())).unwrap();
        let mut config = EndpointConfig::new(url, None, None, None)
            .with_connect_timeout(Duration::from_millis(200))
            .with_warnings_to(record);
        config.addresses = Some(addresses.clone());

        let channel = config.build_channel().await.unwrap();

        let status = HealthClient::new(channel)
            .check(HealthCheckRequest::default())
            .await
            .unwrap()
            .into_inner()
            .status();
        assert_eq!(status, ServingStatus::Serving);
        assert_eq!(
            warnings_about(&addresses),
            [format!(
                "Cannot connect to frontend.example.org at {address} (no answer within 200ms): trying {server}"
            )]
        );
    }

    #[tokio::test]
    async fn returns_the_error_of_the_last_address() {
        let (address, _listener, _filling) = silent().await;
        let addresses = [address, refusing().await];

        let error = CONNECTOR.connect("frontend", &addresses).await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        let expected = format!("cannot connect to {}: ", addresses[1]);
        assert!(error.to_string().starts_with(&expected), "{error}");
        // the last failure is not a warning: it is the error
        assert_eq!(warnings_about(&addresses).len(), 1);
    }

    #[tokio::test]
    async fn fails_without_addresses() {
        let error = CONNECTOR.connect("frontend", &[]).await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert_eq!(error.to_string(), "frontend has no address");
    }

    #[test]
    fn takes_the_host_and_port_of_the_uri() {
        let cases = [
            ("http://frontend:17017", ("frontend", 17017)),
            ("https://frontend", ("frontend", 443)),
            ("http://frontend", ("frontend", 80)),
            ("http://[::1]:17017", ("::1", 17017)),
        ];
        for (uri, expected) in cases {
            let uri: Uri = uri.parse().unwrap();
            assert_eq!(host_and_port(&uri).unwrap(), expected, "{uri}");
        }
    }
}
