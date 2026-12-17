// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Debug messages about the admin commands: what is sent, how long it takes and how it ends.

use std::{
    fmt::Write,
    pin::Pin,
    task::{Context, Poll},
    time::Instant,
};

use cta_protobuf::cta::admin::AdminCmd;
use tokio_stream::Stream;

use super::AdminError;

/// How many items of a list option are shown: there can be thousands of file IDs
const MAX_LIST_ITEMS: usize = 10;

/// Where the messages go.
#[derive(Clone, Copy)]
pub(crate) struct Logger {
    /// Whether there is any use in making the messages
    pub(crate) enabled: fn() -> bool,
    pub(crate) debug: fn(&str),
}

/// The messages of a command: one when it starts, and one when it ends or is abandoned.
pub(super) struct CommandLog(Option<Running>);

struct Running {
    logger: Logger,
    name: String,
    start: Instant,
    /// The records received, for a streaming command
    records: Option<u64>,
}

impl CommandLog {
    /// Logs that `cmd` is sent, if there is an enabled `logger`.
    pub(super) fn start(logger: Option<Logger>, cmd: &AdminCmd) -> Self {
        Self(logger.filter(|logger| (logger.enabled)()).map(|logger| {
            let name = name(cmd);
            (logger.debug)(&format!("Sending admin command: {name}{}", options(cmd)));
            Running {
                logger,
                name,
                start: Instant::now(),
                records: None,
            }
        }))
    }

    /// Logs the end of the command.
    pub(super) fn finish(&mut self, error: Option<&AdminError>) {
        match error {
            None => self.end("OK"),
            Some(error) => match error.status() {
                Some(status) => self.end(&format!("{:?}: {}", status.code(), status.message())),
                None => self.end(&error.to_string()),
            },
        }
    }

    fn end(&mut self, outcome: &str) {
        let Some(running) = self.0.take() else {
            return;
        };
        let records = running
            .records
            .map(|records| format!(", {records} records"))
            .unwrap_or_default();
        (running.logger.debug)(&format!(
            "Admin command {} ended after {:.3?}{records}: {outcome}",
            running.name,
            running.start.elapsed(),
        ));
    }

    /// Follows the records of the command until the end of `stream`.
    pub(super) fn follow<S>(mut self, stream: S) -> Logged<S> {
        if let Some(running) = &mut self.0 {
            running.records = Some(0);
        }
        Logged {
            inner: stream,
            log: self,
        }
    }
}

impl Drop for CommandLog {
    fn drop(&mut self) {
        self.end("interrupted by the client");
    }
}

/// The records of a command, logging how it ends.
pub(super) struct Logged<S> {
    inner: S,
    log: CommandLog,
}

impl<T, S: Stream<Item = Result<T, AdminError>> + Unpin> Stream for Logged<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = Pin::new(&mut self.inner).poll_next(cx);
        match &item {
            Poll::Pending => {}
            Poll::Ready(Some(Ok(_))) => {
                if let Some(records) = self.log.0.as_mut().and_then(|log| log.records.as_mut()) {
                    *records += 1;
                }
            }
            Poll::Ready(Some(Err(error))) => self.log.finish(Some(error)),
            Poll::Ready(None) => self.log.finish(None),
        }
        item
    }
}

/// `tape ls`, or `showqueues` for a command without subcommand
fn name(cmd: &AdminCmd) -> String {
    let command = cmd.cmd().as_str_name();
    let subcommand = cmd.subcmd().as_str_name();
    let mut name = command.trim_start_matches("CMD_").to_lowercase();
    if subcommand != "SUBCMD_NONE" {
        name.push(' ');
        name.push_str(&subcommand.trim_start_matches("SUBCMD_").to_lowercase());
    }
    name
}

/// The options with the names of the protocol: ` FULL=true VID="V1"`
fn options(cmd: &AdminCmd) -> String {
    let mut options = String::new();
    for option in &cmd.option_bool {
        let _ = write!(options, " {}={}", option.key().as_str_name(), option.value);
    }
    for option in &cmd.option_uint64 {
        let _ = write!(options, " {}={}", option.key().as_str_name(), option.value);
    }
    for option in &cmd.option_str {
        let _ = write!(
            options,
            " {}={:?}",
            option.key().as_str_name(),
            option.value
        );
    }
    for option in &cmd.option_str_list {
        let shown = &option.item[..option.item.len().min(MAX_LIST_ITEMS)];
        let _ = write!(options, " {}={shown:?}", option.key().as_str_name());
        if shown.len() < option.item.len() {
            let _ = write!(options, " ({} in total)", option.item.len());
        }
    }
    options
}
