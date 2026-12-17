// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! [`AdminClient`]: sends the typed admin commands to the two admin services of the frontend.

use std::{pin::Pin, time::Duration};

use cta_grpc_common::{AuthorizationInterceptor, EndpointConfig};
use cta_model::ConversionError;
use cta_protobuf::cta::{
    admin::AdminCmd,
    xrd::{
        Request, Response, cta_rpc_client::CtaRpcClient, cta_rpc_stream_client::CtaRpcStreamClient,
    },
};
#[cfg(feature = "json")]
use serde_json::Value;
use tokio_stream::{Stream, StreamExt};
use tonic::{service::interceptor::InterceptedService, transport::Channel};

use super::{
    AdminError,
    commands::{StreamingAdminCmd, UnaryAdminCmd},
    log::{CommandLog, Logger},
    stream::{check_header, check_response_type, records, request, until_error},
    timeout::{IdleTimeout, within},
};

type Service = InterceptedService<Channel, AuthorizationInterceptor>;

/// The items of a streaming admin command.
///
/// The stream ends after the first error.
pub type AdminStream<T> = Pin<Box<dyn Stream<Item = Result<T, AdminError>> + Send>>;

/// An authenticated client for the admin services of the CTA frontend.
///
/// Handles both unary and streaming commands. The sub-clients share the same channel.
#[derive(Clone)]
pub struct AdminClient {
    unary: CtaRpcClient<Service>,
    streaming: CtaRpcStreamClient<Service>,
    timeout: Option<Duration>,
    logger: Option<Logger>,
    /// Where to negotiate the token of each command, when authenticating with Kerberos
    #[cfg(feature = "kerberos")]
    negotiation: Option<Channel>,
}

impl AdminClient {
    /// Connects to the admin endpoint described by `config`.
    ///
    /// # Errors
    ///
    /// Returns [`AdminError::Transport`] if the channel cannot be configured or established, or if the token cannot
    /// be sent as a header.
    pub async fn connect(config: &EndpointConfig) -> Result<Self, AdminError> {
        let channel = config.build_channel().await?;
        let interceptor = AuthorizationInterceptor::new(config.authentication.clone())?;
        Ok(Self::new(channel, interceptor))
    }

    /// Same as [`Self::connect`], but authenticates with the Kerberos ticket of the user (the one of `kinit`) instead of
    /// the token of `config`.
    ///
    /// Each command starts with a negotiation, as the frontend accepts the token it gives for one command only. The
    /// timeout of the client includes it. Requires the `kerberos` feature.
    ///
    /// # Errors
    ///
    /// Returns [`AdminError::Transport`] if the channel cannot be configured or established. Without a valid ticket, it
    /// is the commands which fail, with [`AdminError::Kerberos`].
    #[cfg(feature = "kerberos")]
    pub async fn connect_with_kerberos(config: &EndpointConfig) -> Result<Self, AdminError> {
        let channel = config.build_channel().await?;
        let client = Self::new(channel.clone(), AuthorizationInterceptor::new(None)?);
        Ok(Self {
            negotiation: Some(channel),
            ..client
        })
    }

    fn new(channel: Channel, interceptor: AuthorizationInterceptor) -> Self {
        Self {
            unary: CtaRpcClient::new(InterceptedService::new(
                channel.clone(),
                interceptor.clone(),
            )),
            streaming: CtaRpcStreamClient::new(InterceptedService::new(channel, interceptor)),
            timeout: None,
            logger: None,
            #[cfg(feature = "kerberos")]
            negotiation: None,
        }
    }

    /// The request of `cmd`, with its Kerberos token if there is one.
    // Without the `kerberos` feature, there is nothing to wait for
    #[cfg_attr(not(feature = "kerberos"), expect(clippy::unused_async))]
    async fn request(&self, cmd: AdminCmd) -> Result<tonic::Request<Request>, AdminError> {
        #[cfg_attr(not(feature = "kerberos"), expect(unused_mut))]
        let mut request = tonic::Request::new(request(cmd));
        #[cfg(feature = "kerberos")]
        if let Some(channel) = &self.negotiation {
            let token = super::kerberos::negotiate(channel.clone()).await?;
            request.metadata_mut().insert("authorization", token);
        }
        Ok(request)
    }

    /// Limits how long the commands wait for the frontend, after which they fail with an [`AdminError::Transport`].
    ///
    /// For a streaming command, it applies to the start of the stream and then to each record.
    #[must_use]
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self {
            timeout: Some(timeout),
            ..self
        }
    }

    /// Logs the commands sent with their options, and how they end.
    #[cfg(feature = "python")]
    #[must_use]
    pub(crate) fn with_logger(self, logger: Logger) -> Self {
        Self {
            logger: Some(logger),
            ..self
        }
    }

    /// Sends a unary command to `CtaRpc.Admin` and returns the response.
    ///
    /// # Errors
    ///
    /// Returns the [`AdminError`] matching the gRPC status, or [`AdminError::InvalidResponse`] if the frontend
    /// answered with a non-success response type.
    pub async fn unary<C: UnaryAdminCmd>(&self, cmd: C) -> Result<Response, AdminError> {
        let cmd = cmd.into();
        let mut log = CommandLog::start(self.logger, &cmd);
        let mut client = self.unary.clone();
        let result = within(self.timeout, async {
            let request = self.request(cmd).await?;
            let response = client.admin(request).await?.into_inner();
            check_response_type(response.r#type(), &response.message_txt)?;
            Ok(response)
        })
        .await;
        log.finish(result.as_ref().err());
        result
    }

    /// Same as [`Self::unary`], for the commands whose response carries nothing of interest (adding, changing or
    /// deleting a resource): only tells whether the command succeeded.
    ///
    /// # Errors
    ///
    /// Same as [`Self::unary`].
    pub async fn run<C: UnaryAdminCmd>(&self, cmd: C) -> Result<(), AdminError> {
        self.unary(cmd).await.map(drop)
    }

    /// Sends a streaming command to `CtaRpcStream.GenericAdminStream` and returns its records.
    ///
    /// The stream header is read before returning, so that the errors reported at the start of the command (user
    /// errors, authentication, ...) are returned here rather than as the first item of the stream.
    ///
    /// # Errors
    ///
    /// Returns the [`AdminError`] matching the gRPC status or the stream header, or
    /// [`AdminError::InvalidResponse`] if the stream does not start with a header. The items of the stream are
    /// [`AdminError::InvalidResponse`] for a record of another type than [`StreamingAdminCmd::Item`].
    pub async fn stream<C: StreamingAdminCmd>(
        &self,
        cmd: C,
    ) -> Result<AdminStream<C::Item>, AdminError> {
        let cmd = cmd.into();
        let mut log = CommandLog::start(self.logger, &cmd);
        let mut client = self.streaming.clone();
        let stream = within(self.timeout, async {
            let request = self.request(cmd).await?;
            let mut stream = client.generic_admin_stream(request).await?.into_inner();
            check_header(&mut stream).await?;
            Ok(stream)
        })
        .await
        .inspect_err(|error| log.finish(Some(error)))?;
        let records = Box::pin(records(stream, C::item));
        let records = log.follow(IdleTimeout::new(records, self.timeout));
        Ok(Box::pin(until_error(records)))
    }

    /// Same as [`Self::stream`], but returns each record as the proto3 JSON printed by `cta-admin --jsonl`
    /// (lowerCamelCase keys, 64-bit integers as strings, enums as names, defaults always printed). Requires the
    /// `json` feature.
    ///
    /// # Errors
    ///
    /// See [`Self::stream`]; a record that cannot be serialized is an [`AdminError::InvalidResponse`] item.
    #[cfg(feature = "json")]
    pub async fn stream_json<C>(&self, cmd: C) -> Result<AdminStream<Value>, AdminError>
    where
        C: StreamingAdminCmd,
        C::Item: serde::Serialize,
    {
        let items = self.stream(cmd).await?;
        Ok(Box::pin(until_error(items.map(|item| {
            serde_json::to_value(item?).map_err(|e| {
                AdminError::invalid_response_from("cannot serialize the record as JSON", e)
            })
        }))))
    }

    /// Same as [`Self::stream`], but converts each record into the domain type `T` (see [`cta_model`]).
    ///
    /// # Errors
    ///
    /// See [`Self::stream`]; a record that cannot be converted is an [`AdminError::InvalidResponse`] item.
    pub async fn stream_as<C, T>(&self, cmd: C) -> Result<AdminStream<T>, AdminError>
    where
        C: StreamingAdminCmd,
        T: TryFrom<C::Item, Error = ConversionError> + Send + 'static,
    {
        let items = self.stream(cmd).await?;
        Ok(Box::pin(until_error(
            items.map(|item| T::try_from(item?).map_err(AdminError::from)),
        )))
    }
}

#[cfg(test)]
mod tests;
