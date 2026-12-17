// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The server side of the Kerberos authentication, with the keytab of `KRB5_KTNAME`.

use std::{
    collections::HashSet,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use base64::{Engine, prelude::BASE64_STANDARD};
use cta_protobuf::cta::xrd::{
    KerberosAuthenticationRequest, KerberosAuthenticationResponse, negotiation_server::Negotiation,
};
use libgssapi::context::ServerCtx;
use tokio::sync::mpsc;
use tokio_stream::{Stream, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};

/// Gives the tokens, and accepts each of them once as the real frontend does.
pub(crate) struct Kerberos {
    principal: String,
    /// Complete the negotiation without the proof of its identity
    impostor: bool,
    count: AtomicUsize,
    tokens: Mutex<HashSet<String>>,
}

impl Kerberos {
    pub(crate) fn new(principal: String, impostor: bool) -> Arc<Self> {
        Arc::new(Self {
            principal,
            impostor,
            count: AtomicUsize::new(0),
            tokens: Mutex::default(),
        })
    }

    /// Checks the `authorization` header of a command.
    pub(crate) fn check(&self, authorization: Option<&str>) -> Result<(), Status> {
        authorization
            .and_then(|header| header.strip_prefix("Negotiate "))
            .filter(|token| self.tokens.lock().expect("not poisoned").remove(*token))
            .map(drop)
            .ok_or_else(|| Status::unauthenticated("invalid Kerberos token"))
    }

    async fn serve(
        &self,
        mut requests: Streaming<KerberosAuthenticationRequest>,
        responses: &mpsc::Sender<Result<KerberosAuthenticationResponse, Status>>,
    ) -> Result<(), Status> {
        let send = async |response| {
            let closed = |_| Status::cancelled("the client is gone");
            responses.send(Ok(response)).await.map_err(closed)
        };
        send(KerberosAuthenticationResponse {
            service_principal_name: self.principal.clone(),
            ..Default::default()
        })
        .await?;
        let request = requests
            .message()
            .await?
            .ok_or_else(|| Status::cancelled("the client is gone"))?;
        // Kerberos only takes one step on the side of the server
        let answer = ServerCtx::new(None).step(&request.challenge, None);
        let response = match answer {
            Ok(answer) => {
                let token = format!("token-{}", self.count.fetch_add(1, Ordering::Relaxed));
                let encoded = BASE64_STANDARD.encode(&token);
                self.tokens.lock().expect("not poisoned").insert(encoded);
                KerberosAuthenticationResponse {
                    is_complete: true,
                    challenge: answer
                        .filter(|_| !self.impostor)
                        .map(|answer| answer.to_vec())
                        .unwrap_or_default(),
                    token: token.into_bytes(),
                    ..Default::default()
                }
            }
            Err(e) => KerberosAuthenticationResponse {
                error_msg: format!("Negotiation request failed: {e}"),
                ..Default::default()
            },
        };
        send(response).await
    }
}

/// The service, which needs to outlive the call.
pub(crate) struct NegotiationService(pub(crate) Arc<Kerberos>);

#[tonic::async_trait]
impl Negotiation for NegotiationService {
    type NegotiateStream =
        Pin<Box<dyn Stream<Item = Result<KerberosAuthenticationResponse, Status>> + Send>>;

    async fn negotiate(
        &self,
        request: Request<Streaming<KerberosAuthenticationRequest>>,
    ) -> Result<Response<Self::NegotiateStream>, Status> {
        let (sender, receiver) = mpsc::channel(1);
        let kerberos = self.0.clone();
        tokio::spawn(async move {
            if let Err(status) = kerberos.serve(request.into_inner(), &sender).await {
                // It fails if the client is gone, with nobody to tell
                let _ = sender.send(Err(status)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}
