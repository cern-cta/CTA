// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The work of the scheduler: the queues of user requests, the failed requests and the repack requests

mod failed_request;
mod queue;
mod repack_queue;
mod request_type;
#[cfg(test)]
mod tests;

pub use failed_request::{FailedRequest, FailedRequestDiskFile, FailedRequestSummary};
#[cfg(feature = "python")]
pub use failed_request::{PyFailedRequest, PyFailedRequestDiskFile, PyFailedRequestSummary};
pub use queue::{GroupBy, MixedRequestTypesError, OrderBy, Queue, QueueSummary, summarize};
#[cfg(feature = "python")]
pub use queue::{PyQueue, PyQueueSummary, py_summarize};
#[cfg(feature = "python")]
pub use repack_queue::{PyRepackDestination, PyRepackQueue, PyRepackStartInfo, PyRepackStatistics};
pub use repack_queue::{
    RepackDestination, RepackOperation, RepackQueue, RepackStartInfo, RepackState, RepackStatistics,
};
pub use request_type::RequestType;
