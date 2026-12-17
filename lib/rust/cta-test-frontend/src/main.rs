// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    pin::Pin,
    time::Duration,
};

use anyhow::Context;
use clap::{Parser, ValueEnum};
use cta_protobuf::cta::{
    admin::{
        AdminCmd, TapeLsItem, TapePoolLsItem, VersionItem,
        admin_cmd::{Cmd, SubCmd},
        option_string::Key,
    },
    xrd::{
        Data as XrdData, Request, Response, StreamResponse,
        cta_rpc_server::{CtaRpc, CtaRpcServer},
        cta_rpc_stream_server::{CtaRpcStream, CtaRpcStreamServer},
        data::Data,
        request::Request as RequestType,
        response::ResponseType,
        stream_response::Contents,
    },
};
use serde::de::DeserializeOwned;
use serde_json::json;
use tokio_stream::{Stream, StreamExt, wrappers::TcpListenerStream};
use tonic::{
    Status,
    transport::{Identity, Server, ServerTlsConfig},
};

#[derive(Parser)]
struct Args {
    /// Directory of the `cta-admin --jsonl` samples
    #[arg(long)]
    data: PathBuf,
    /// File the received commands are appended to
    #[arg(long)]
    record: PathBuf,
    /// How to answer the commands
    #[arg(long, value_enum, default_value_t = Scenario::Normal)]
    scenario: Scenario,
    /// PEM file with a certificate and its private key, to serve https
    #[arg(long)]
    tls: Option<PathBuf>,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Scenario {
    /// Answer every command successfully
    Normal,
    /// Ignore the filters of the listings
    Unfiltered,
    /// Reject every command as a user error
    UserError,
    /// Fail to process every command
    ApiError,
    /// Never answer
    Hang,
    /// Pause between the records of a listing
    SlowStream,
    /// Never send anything after the first record of a listing
    HangingStream,
    /// Fail after the first record of a listing
    FailingStream,
}

/// The pause of [`Scenario::SlowStream`]
const PAUSE: Duration = Duration::from_millis(300);

struct Frontend {
    args: Args,
}

type Frames = Pin<Box<dyn Stream<Item = Result<StreamResponse, Status>> + Send>>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut server = Server::builder();
    let mut scheme = "http";
    if let Some(file) = &args.tls {
        let pem = fs::read(file).with_context(|| format!("cannot read {}", file.display()))?;
        server =
            server.tls_config(ServerTlsConfig::new().identity(Identity::from_pem(&pem, &pem)))?;
        scheme = "https";
    }
    println!("{scheme}://{}", listener.local_addr()?);
    std::io::stdout().flush()?;

    let frontend = std::sync::Arc::new(Frontend { args });
    server
        .add_service(CtaRpcServer::from_arc(frontend.clone()))
        .add_service(CtaRpcStreamServer::from_arc(frontend))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await?;
    Ok(())
}

impl Frontend {
    /// Records the command, then fails or hangs if the scenario says so.
    async fn receive(
        &self,
        rpc: &str,
        request: tonic::Request<Request>,
    ) -> Result<AdminCmd, Status> {
        let authorization = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned);
        let Some(RequestType::Admincmd(cmd)) = request.into_inner().request else {
            return Err(Status::invalid_argument("not an admin command"));
        };
        self.record(&json!({ "rpc": rpc, "authorization": authorization, "command": cmd }))
            .map_err(|e| Status::internal(format!("{e:#}")))?;
        match self.args.scenario {
            Scenario::UserError => Err(Status::invalid_argument("rejected by the test frontend")),
            Scenario::ApiError => Err(Status::unknown("failure of the test frontend")),
            Scenario::Hang => std::future::pending().await,
            _ => Ok(*cmd),
        }
    }

    fn record(&self, call: &serde_json::Value) -> anyhow::Result<()> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.args.record)?;
        Ok(writeln!(file, "{call}")?)
    }

    /// The records answering `cmd`.
    fn records(&self, cmd: &AdminCmd) -> anyhow::Result<Vec<Data>> {
        let data = &self.args.data;
        Ok(match (cmd.cmd(), cmd.subcmd()) {
            (Cmd::Version, _) => vec![Data::VersionItem(version(cmd)?)],
            (Cmd::Tape, SubCmd::SubcmdLs) => load::<TapeLsItem>(&data.join("tapes.jsonl"))?
                .into_iter()
                .filter(|tape| self.selects(cmd, Key::Vid, &tape.vid))
                .map(Data::TalsItem)
                .collect(),
            (Cmd::Tapepool, SubCmd::SubcmdLs) => {
                load::<TapePoolLsItem>(&data.join("tape_pools.jsonl"))?
                    .into_iter()
                    .filter(|pool| self.selects(cmd, Key::TapePool, &pool.name))
                    .map(Data::TplsItem)
                    .collect()
            }
            (cmd, _) => anyhow::bail!("no sample for {cmd:?}"),
        })
    }

    /// Whether the option `key` of `cmd`, if given, is `value`.
    fn selects(&self, cmd: &AdminCmd, key: Key, value: &str) -> bool {
        self.args.scenario == Scenario::Unfiltered
            || cmd
                .option_str
                .iter()
                .filter(|option| option.key() == key)
                .all(|option| option.value == value)
    }
}

/// The records of a `cta-admin --jsonl` sample.
fn load<T: DeserializeOwned>(path: &Path) -> anyhow::Result<Vec<T>> {
    let sample =
        fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
    sample
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).context("invalid sample"))
        .collect()
}

/// The answer to `version`, with the versions of the client as the real frontend does.
fn version(cmd: &AdminCmd) -> anyhow::Result<VersionItem> {
    Ok(serde_json::from_value(json!({
        "clientVersion": {
            "ctaVersion": cmd.client_version,
            "xrootdSsiProtobufInterfaceVersion": cmd.protobuf_tag,
        },
        "serverVersion": { "ctaVersion": "6.1-1", "xrootdSsiProtobufInterfaceVersion": "v1.33" },
        "catalogueConnectionString": "postgresql:test",
        "catalogueVersion": "15.0",
        "isUpgrading": false,
        "schedulerBackendName": "test",
        "instanceName": "cta-test",
    }))?)
}

fn response() -> Response {
    Response {
        r#type: ResponseType::RspSuccess.into(),
        ..Default::default()
    }
}

fn not_an_admin_rpc() -> Result<tonic::Response<Response>, Status> {
    Err(Status::unimplemented("not an admin RPC"))
}

#[tonic::async_trait]
impl CtaRpc for Frontend {
    async fn generic_request(
        &self,
        _: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        not_an_admin_rpc()
    }
    async fn create(
        &self,
        _: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        not_an_admin_rpc()
    }
    async fn archive(
        &self,
        _: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        not_an_admin_rpc()
    }
    async fn retrieve(
        &self,
        _: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        not_an_admin_rpc()
    }
    async fn delete(
        &self,
        _: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        not_an_admin_rpc()
    }
    async fn cancel_retrieve(
        &self,
        _: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        not_an_admin_rpc()
    }

    async fn admin(
        &self,
        request: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        self.receive("Admin", request).await?;
        Ok(tonic::Response::new(response()))
    }
}

#[tonic::async_trait]
impl CtaRpcStream for Frontend {
    type TapeLsStream = Frames;
    type GenericAdminStreamStream = Frames;

    async fn tape_ls(&self, _: tonic::Request<Request>) -> Result<tonic::Response<Frames>, Status> {
        Err(Status::unimplemented("TapeLs is not implemented"))
    }

    async fn generic_admin_stream(
        &self,
        request: tonic::Request<Request>,
    ) -> Result<tonic::Response<Frames>, Status> {
        let cmd = self.receive("GenericAdminStream", request).await?;
        let records = self
            .records(&cmd)
            .map_err(|e| Status::unknown(format!("{e:#}")))?;
        let header = Contents::Header(Box::new(response()));
        let records = records
            .into_iter()
            .map(|data| Contents::Data(Box::new(XrdData { data: Some(data) })));
        let header = tokio_stream::once(Ok(frame(header)));
        let records = tokio_stream::iter(records.map(|record| Ok(frame(record))));
        let frames: Frames = match self.args.scenario {
            Scenario::SlowStream => Box::pin(header.chain(records.throttle(PAUSE))),
            Scenario::HangingStream => {
                Box::pin(header.chain(records.take(1)).chain(tokio_stream::pending()))
            }
            Scenario::FailingStream => Box::pin(header.chain(records.take(1)).chain(
                tokio_stream::once(Err(Status::unknown("failure of the test frontend"))),
            )),
            _ => Box::pin(header.chain(records)),
        };
        Ok(tonic::Response::new(frames))
    }
}

fn frame(contents: Contents) -> StreamResponse {
    StreamResponse {
        contents: Some(contents),
    }
}
