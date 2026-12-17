// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The Kerberos authentication of the admin commands.
//!
//! The frontend gives a token to a client which authenticates with the `Negotiation.Negotiate` call. It accepts this
//! token for one command only, within a minute, so that each command needs its own negotiation.

use base64::{Engine, prelude::BASE64_STANDARD};
use cta_protobuf::cta::xrd::{
    KerberosAuthenticationRequest, KerberosAuthenticationResponse,
    negotiation_client::NegotiationClient,
};
use libgssapi::{
    context::{ClientCtx, CtxFlags, SecurityContext},
    name::Name,
    oid::{GSS_MECH_KRB5, GSS_NT_KRB5_PRINCIPAL},
};
use tokio::{sync::mpsc, task::spawn_blocking};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Code, Status, Streaming,
    metadata::{Ascii, MetadataValue},
    transport::Channel,
};

use super::AdminError;

/// Authenticates the user of the default Kerberos credentials (those of `kinit`) and the frontend to each other.
///
/// Returns the `authorization` header of one command.
pub(super) async fn negotiate(channel: Channel) -> Result<MetadataValue<Ascii>, AdminError> {
    let (requests, receiver) = mpsc::channel(1);
    let mut responses = NegotiationClient::new(channel)
        .negotiate(ReceiverStream::new(receiver))
        .await
        .map_err(refused)?
        .into_inner();

    let principal = receive(&mut responses).await?.service_principal_name;
    let name = Name::new(principal.as_bytes(), Some(GSS_NT_KRB5_PRINCIPAL))
        .map_err(|e| failed(format!("invalid service principal {principal:?}: {e}")))?;
    let flags =
        CtxFlags::GSS_C_MUTUAL_FLAG | CtxFlags::GSS_C_REPLAY_FLAG | CtxFlags::GSS_C_SEQUENCE_FLAG;
    let mut context = ClientCtx::new(None, name, flags, Some(GSS_MECH_KRB5));
    let mut challenge = None;
    loop {
        let answer;
        (context, answer) = step(context, challenge).await?;
        let Some(answer) = answer else {
            return Err(failed("the frontend did not complete the negotiation"));
        };
        let request = KerberosAuthenticationRequest {
            challenge: answer,
            service_principal_name: principal.clone(),
        };
        // It only fails once the call has ended, which the next response tells with its reason
        let _ = requests.send(request).await;

        let response = receive(&mut responses).await?;
        if !response.is_complete {
            challenge = Some(response.challenge);
            continue;
        }
        // With mutual authentication, the context is only complete once the frontend has proved its identity
        let proven = step(context, Some(response.challenge))
            .await
            .is_ok_and(|(context, _)| context.is_complete());
        if !proven {
            return Err(failed("the frontend did not prove its identity"));
        }
        return header(&response.token);
    }
}

/// Does one step of the negotiation, which may read files and contact the KDC.
async fn step(
    mut context: ClientCtx,
    challenge: Option<Vec<u8>>,
) -> Result<(ClientCtx, Option<Vec<u8>>), AdminError> {
    spawn_blocking(move || {
        let answer = context
            .step(challenge.as_deref(), None)
            .map_err(|e| failed(e.to_string()))?;
        Ok((context, answer.map(|answer| answer.to_vec())))
    })
    .await
    .map_err(|e| failed(e.to_string()))?
}

async fn receive(
    responses: &mut Streaming<KerberosAuthenticationResponse>,
) -> Result<KerberosAuthenticationResponse, AdminError> {
    let response = responses
        .message()
        .await
        .map_err(refused)?
        .ok_or_else(|| failed("the frontend ended the negotiation"))?;
    if response.error_msg.is_empty() {
        Ok(response)
    } else {
        Err(failed(response.error_msg))
    }
}

/// The header of a command authenticated with `token`.
fn header(token: &[u8]) -> Result<MetadataValue<Ascii>, AdminError> {
    if token.is_empty() {
        return Err(failed("the frontend did not return a token"));
    }
    let mut header: MetadataValue<Ascii> = format!("Negotiate {}", BASE64_STANDARD.encode(token))
        .parse()
        .expect("base64 should be valid in a header");
    // Keeps the credential out of the logs: the value is redacted when formatted for debugging.
    header.set_sensitive(true);
    Ok(header)
}

fn refused(status: Status) -> AdminError {
    if status.code() == Code::Unimplemented {
        failed("the frontend does not support it")
    } else {
        status.into()
    }
}

fn failed(message: impl Into<String>) -> AdminError {
    AdminError::Kerberos(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_has_the_encoded_token_but_does_not_print_it() {
        let header = header(b"token").unwrap();
        assert_eq!(header.to_str().unwrap(), "Negotiate dG9rZW4=");
        assert!(!format!("{header:?}").contains("dG9rZW4="));
    }

    #[test]
    fn empty_token_is_rejected() {
        assert!(matches!(header(b""), Err(AdminError::Kerberos(_))));
    }
}
