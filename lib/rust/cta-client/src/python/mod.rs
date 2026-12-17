// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The Python client of the admin API (feature `python`).
//!
//! [`PyAdminClient`] connects on first use, and gives the data access objects of Python, which implement the protocols
//! of `cta.sdk.daos.protocols`. `#[py_dao]` generates them next to the Rust ones: `PyTapeDao` for
//! [`Tapes`](crate::admin::dao::Tapes). The unit tests of `cta-sdk` check that the arguments have the names and the
//! defaults of the protocols.

mod client;
mod dao;
mod error;
mod runtime;

pub(crate) use client::Connection;
pub use client::PyAdminClient;
pub use dao::{Argument, PyRecords};
pub(crate) use dao::{file_id, run};
