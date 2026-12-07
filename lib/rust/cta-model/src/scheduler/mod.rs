// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The work of the scheduler: the queues of user requests, the failed requests and the repack requests

mod failed_request;
mod repack_request;
mod request_type;
#[cfg(test)]
mod tests;
mod user_request;

pub use failed_request::{FailedRequest, FailedRequestDiskFile, FailedRequestSummary};
pub use repack_request::{
    RepackDestination, RepackOperation, RepackRequest, RepackStartInfo, RepackState,
    RepackStatistics,
};
pub use request_type::RequestType;
pub use user_request::{
    GroupBy, MixedRequestTypesError, OrderBy, UserRequest, UserRequestSummary, summarize,
};
