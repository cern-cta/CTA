// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

#[cfg(feature = "kerberos")]
mod kerberos;

use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::{self, Poll},
    time::Duration,
};

use anyhow::Context;
use clap::{Parser, ValueEnum};
use cta_protobuf::cta::{
    admin::{
        ActivityMountRuleLsItem, AdminCmd, AdminLsItem, ArchiveRouteLsItem, DiskInstanceLsItem,
        DiskInstanceSpaceLsItem, DiskSystemLsItem, DriveLsItem, FailedRequestLsItem,
        GroupMountRuleLsItem, LogicalLibraryLsItem, MediaTypeLsItem, MountPolicyLsItem,
        PhysicalLibraryLsItem, RecycleTapeFileLsItem, RepackLsItem, RequesterMountRuleLsItem,
        ShowQueuesItem, StorageClassLsItem, TapeFileLsItem, TapeLsItem, TapePoolLsItem,
        VersionItem, VirtualOrganizationLsItem,
        admin_cmd::{Cmd, SubCmd},
        option_boolean, option_str_list,
        option_string::Key,
        option_u_int64,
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
    body::Body,
    codegen::{Service, http},
    server::NamedService,
    transport::{Identity, Server, ServerTlsConfig},
};
use tonic_health::pb::{
    HealthCheckRequest, HealthCheckResponse,
    health_check_response::ServingStatus,
    health_server::{Health, HealthServer},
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
    /// Only accept the admin commands authenticated with Kerberos, for this service principal of the keytab
    #[cfg(feature = "kerberos")]
    #[arg(long)]
    kerberos: Option<String>,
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
    /// Answer the health checks as not serving
    NotServing,
    /// Complete the Kerberos negotiation without proving the identity of the frontend
    #[cfg(feature = "kerberos")]
    Impostor,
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
    #[cfg(feature = "kerberos")]
    kerberos: Option<Arc<kerberos::Kerberos>>,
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

    #[cfg(feature = "kerberos")]
    let kerberos = args
        .kerberos
        .clone()
        .map(|principal| kerberos::Kerberos::new(principal, args.scenario == Scenario::Impostor));
    #[cfg(feature = "kerberos")]
    let negotiation = kerberos.clone().map(|kerberos| {
        cta_protobuf::cta::xrd::negotiation_server::NegotiationServer::new(
            kerberos::NegotiationService(kerberos),
        )
    });
    let frontend = Arc::new(Frontend {
        args,
        #[cfg(feature = "kerberos")]
        kerberos,
    });
    let router = server
        .add_service(CtaRpcServer::from_arc(frontend.clone()))
        .add_service(CtaRpcStreamServer::from_arc(frontend.clone()))
        .add_service(RecordAuthority {
            service: HealthServer::from_arc(frontend.clone()),
            frontend,
        });
    #[cfg(feature = "kerberos")]
    let router = router.add_optional_service(negotiation);
    router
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
        let authorization = header(&request, "authorization");
        #[cfg(feature = "kerberos")]
        if let Some(kerberos) = &self.kerberos {
            kerberos.check(authorization.as_deref())?;
        }
        let Some(RequestType::Admincmd(cmd)) = request.into_inner().request else {
            return Err(Status::invalid_argument("not an admin command"));
        };
        self.record(&json!({ "rpc": rpc, "authorization": authorization, "command": cmd }))
            .map_err(|e| Status::internal(format!("{e:#}")))?;
        self.fail(Status::invalid_argument).await?;
        Ok(*cmd)
    }

    /// Fails or hangs if the scenario says so. `user_error` is the status the API uses for the errors of the user.
    async fn fail(&self, user_error: fn(&'static str) -> Status) -> Result<(), Status> {
        match self.args.scenario {
            Scenario::UserError => Err(user_error("rejected by the test frontend")),
            Scenario::ApiError => Err(Status::unknown("failure of the test frontend")),
            Scenario::Hang => std::future::pending().await,
            _ => Ok(()),
        }
    }

    /// Records a workflow event, and answers with `response`.
    async fn event(
        &self,
        rpc: &str,
        request: tonic::Request<Request>,
        response: Response,
    ) -> Result<tonic::Response<Response>, Status> {
        let authorization = header(&request, "authorization");
        let timeout = header(&request, "grpc-timeout");
        let Some(RequestType::Notification(event)) = request.into_inner().request else {
            return Err(Status::invalid_argument("not a workflow event"));
        };
        self.record(&json!({
            "rpc": rpc,
            "authorization": authorization,
            "timeout": timeout,
            "notification": event,
        }))
        .map_err(|e| Status::internal(format!("{e:#}")))?;
        self.fail(Status::aborted).await?;
        Ok(tonic::Response::new(response))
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
        Ok(match (cmd.cmd(), cmd.subcmd()) {
            (Cmd::Version, _) => vec![Data::VersionItem(version(cmd)?)],
            (Cmd::Failedrequest, _) if has_flag(cmd, option_boolean::Key::Summary) => {
                failed_request_summary()?
            }
            (Cmd::Admin, _) => {
                self.sample("admin_users", Data::AdlsItem, |_: &AdminLsItem| true)?
            }
            (Cmd::Activitymountrule, _) => self.sample(
                "activity_mount_rules",
                Data::AmrlsItem,
                |_: &ActivityMountRuleLsItem| true,
            )?,
            (Cmd::Archiveroute, _) => self.sample(
                "archive_routes",
                Data::ArlsItem,
                |_: &ArchiveRouteLsItem| true,
            )?,
            (Cmd::Diskinstance, _) => self.sample(
                "disk_instances",
                Data::DilsItem,
                |_: &DiskInstanceLsItem| true,
            )?,
            (Cmd::Diskinstancespace, _) => self.sample(
                "disk_instance_spaces",
                Data::DislsItem,
                |_: &DiskInstanceSpaceLsItem| true,
            )?,
            (Cmd::Disksystem, _) => {
                self.sample("disk_systems", Data::DslsItem, |_: &DiskSystemLsItem| true)?
            }
            (Cmd::Drive, _) => self.sample("drives", Data::DrlsItem, |_: &DriveLsItem| true)?,
            (Cmd::Failedrequest, _) => self.sample(
                "failed_requests",
                Data::FrlsItem,
                |_: &FailedRequestLsItem| true,
            )?,
            (Cmd::Groupmountrule, _) => self.sample(
                "group_mount_rules",
                Data::GmrlsItem,
                |_: &GroupMountRuleLsItem| true,
            )?,
            (Cmd::Logicallibrary, _) => self.sample(
                "logical_libraries",
                Data::LllsItem,
                |_: &LogicalLibraryLsItem| true,
            )?,
            (Cmd::Mediatype, _) => {
                self.sample("media_types", Data::MtlsItem, |_: &MediaTypeLsItem| true)?
            }
            (Cmd::Mountpolicy, _) => {
                self.sample("mount_policies", Data::MplsItem, |_: &MountPolicyLsItem| {
                    true
                })?
            }
            (Cmd::Physicallibrary, _) => self.sample(
                "physical_libraries",
                Data::PllsItem,
                |_: &PhysicalLibraryLsItem| true,
            )?,
            (Cmd::Recycletapefile, _) => self.sample(
                "recycle_bin_tape_files",
                Data::RtflsItem,
                |file: &RecycleTapeFileLsItem| {
                    self.selects(cmd, Key::Vid, &file.vid)
                        && self.selects(cmd, Key::Instance, &file.disk_instance)
                        && self.selects_file(cmd, &file.disk_file_id)
                        && self.selects_number(cmd, file.archive_file_id)
                },
            )?,
            (Cmd::Repack, _) => {
                self.sample("repacks", Data::RelsItem, |record: &RepackLsItem| {
                    self.selects(cmd, Key::Vid, &record.vid)
                })?
            }
            (Cmd::Requestermountrule, _) => self.sample(
                "user_mount_rules",
                Data::RmrlsItem,
                |_: &RequesterMountRuleLsItem| true,
            )?,
            (Cmd::Showqueues, _) => {
                self.sample("requests", Data::SqItem, |_: &ShowQueuesItem| true)?
            }
            (Cmd::Storageclass, _) => self.sample(
                "storage_classes",
                Data::SclsItem,
                |_: &StorageClassLsItem| true,
            )?,
            (Cmd::Tape, SubCmd::SubcmdLs) => {
                self.sample("tapes", Data::TalsItem, |record: &TapeLsItem| {
                    self.selects(cmd, Key::Vid, &record.vid)
                })?
            }
            (Cmd::Tapefile, _) => {
                self.sample("tape_files", Data::TflsItem, |file: &TapeFileLsItem| {
                    let disk = file.df.as_ref();
                    self.selects(cmd, Key::Vid, file.tf.as_ref().map_or("", |tape| &tape.vid))
                        && self.selects(
                            cmd,
                            Key::Instance,
                            disk.map_or("", |disk| &disk.disk_instance),
                        )
                        && self.selects_file(cmd, disk.map_or("", |disk| &disk.disk_id))
                        && self.selects_number(
                            cmd,
                            file.af.as_ref().map_or(0, |archive| archive.archive_id),
                        )
                })?
            }
            (Cmd::Tapepool, _) => {
                self.sample("tape_pools", Data::TplsItem, |record: &TapePoolLsItem| {
                    self.selects(cmd, Key::TapePool, &record.name)
                })?
            }
            (Cmd::Virtualorganization, _) => self.sample(
                "virtual_organizations",
                Data::VolsItem,
                |_: &VirtualOrganizationLsItem| true,
            )?,
            (cmd, _) => anyhow::bail!("no sample for {cmd:?}"),
        })
    }

    /// The records of the sample `name` for which `select` is true.
    fn sample<T: DeserializeOwned>(
        &self,
        name: &str,
        data: fn(T) -> Data,
        select: impl Fn(&T) -> bool,
    ) -> anyhow::Result<Vec<Data>> {
        let records: Vec<T> = load(&self.args.data.join(name).with_extension("jsonl"))?;
        Ok(records.into_iter().filter(select).map(data).collect())
    }

    /// Whether the archive file ID of `cmd`, if given, is `value`.
    fn selects_number(&self, cmd: &AdminCmd, value: u64) -> bool {
        self.args.scenario == Scenario::Unfiltered
            || cmd
                .option_uint64
                .iter()
                .filter(|option| option.key() == option_u_int64::Key::ArchiveFileId)
                .all(|option| option.value == value)
    }

    /// Whether the disk file IDs of `cmd`, if given, contain `value`.
    fn selects_file(&self, cmd: &AdminCmd, value: &str) -> bool {
        self.selects(cmd, Key::DiskFileId, value)
            && (self.args.scenario == Scenario::Unfiltered
                || cmd
                    .option_str_list
                    .iter()
                    .filter(|option| option.key() == option_str_list::Key::FileId)
                    .all(|option| option.item.iter().any(|item| item == value)))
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

fn has_flag(cmd: &AdminCmd, key: option_boolean::Key) -> bool {
    cmd.option_bool
        .iter()
        .any(|option| option.key() == key && option.value)
}

/// The answer to `failedrequest ls --summary`, whose total the clients drop.
fn failed_request_summary() -> anyhow::Result<Vec<Data>> {
    [
        ("ARCHIVE_REQUEST", 2, 20),
        ("RETRIEVE_REQUEST", 1, 10),
        ("TOTAL", 3, 30),
    ]
    .into_iter()
    .map(|(request_type, files, size)| {
        Ok(Data::FrlsSummary(serde_json::from_value(json!({
            "requestType": request_type,
            "totalFiles": files,
            "totalSize": size,
            "schedulerBackendName": "test",
            "instanceName": "cta-test",
        }))?))
    })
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

fn header(request: &tonic::Request<Request>, name: &str) -> Option<String> {
    let value = request.metadata().get(name)?;
    value.to_str().ok().map(ToOwned::to_owned)
}

/// The answer to the events which queue a request
fn queued() -> Response {
    Response {
        request_objectstore_id: "test-request".to_owned(),
        ..response()
    }
}

#[tonic::async_trait]
impl CtaRpc for Frontend {
    async fn generic_request(
        &self,
        _: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        Err(Status::unimplemented("GenericRequest is not implemented"))
    }
    async fn create(
        &self,
        request: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        let response = Response {
            archive_file_id: "4242".to_owned(),
            ..response()
        };
        self.event("Create", request, response).await
    }
    async fn archive(
        &self,
        request: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        self.event("Archive", request, queued()).await
    }
    async fn retrieve(
        &self,
        request: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        self.event("Retrieve", request, queued()).await
    }
    async fn delete(
        &self,
        request: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        self.event("Delete", request, response()).await
    }
    async fn cancel_retrieve(
        &self,
        request: tonic::Request<Request>,
    ) -> Result<tonic::Response<Response>, Status> {
        self.event("CancelRetrieve", request, response()).await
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

/// Records the authority of the requests, which the gRPC services do not see.
#[derive(Clone)]
struct RecordAuthority<S> {
    service: S,
    frontend: Arc<Frontend>,
}

impl<S: NamedService> NamedService for RecordAuthority<S> {
    const NAME: &'static str = S::NAME;
}

impl<S: Service<http::Request<Body>>> Service<http::Request<Body>> for RecordAuthority<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.service.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let authority = request.uri().authority().map(ToString::to_string);
        self.frontend
            .record(&json!({ "rpc": request.uri().path(), "authority": authority }))
            .expect("the request should be recorded");
        self.service.call(request)
    }
}

#[tonic::async_trait]
impl Health for Frontend {
    type WatchStream = Pin<Box<dyn Stream<Item = Result<HealthCheckResponse, Status>> + Send>>;

    async fn check(
        &self,
        _: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<HealthCheckResponse>, Status> {
        self.fail(Status::invalid_argument).await?;
        let status = match self.args.scenario {
            Scenario::NotServing => ServingStatus::NotServing,
            _ => ServingStatus::Serving,
        };
        Ok(tonic::Response::new(HealthCheckResponse {
            status: status.into(),
        }))
    }

    async fn watch(
        &self,
        _: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("Watch is not implemented"))
    }
}
