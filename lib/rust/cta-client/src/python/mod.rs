// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The Python clients of the admin and workflow APIs (feature `python`).
//!
//! [`PyAdminClient`] connects on first use, and gives the data access objects of Python, which implement the protocols
//! of `cta.sdk.daos.protocols`. `#[py_dao]` generates them next to the Rust ones: `PyTapeDao` for
//! [`Tapes`](crate::admin::dao::Tapes). The unit tests of `cta-sdk` check that the arguments have the names and the
//! defaults of the protocols.
//!
//! [`PyWorkflowClient`] sends the events of [`cta_model::events`], and [`check_health`] tells whether a server is
//! serving.
//!
//! The clients log the connections, the commands and the events at the `DEBUG` level of the `cta.sdk` logger of Python.

mod client;
mod dao;
mod endpoint;
mod error;
mod health;
mod log;
mod runtime;
mod workflow;

pub(crate) use client::Connection;
pub use client::PyAdminClient;
pub use dao::{Argument, PyRecords};
pub(crate) use dao::{file_id, run};
pub use health::check_health;
pub use workflow::PyWorkflowClient;
