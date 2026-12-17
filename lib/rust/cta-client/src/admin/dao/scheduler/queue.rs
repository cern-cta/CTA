// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The queues of the scheduler

use bon::bon;
use cta_client_macros::{admin_dao, py_dao};
use cta_model::scheduler::{Queue, RequestType};

use crate::admin::{AdminError, AdminStream, commands::show_queues::ShowQueues, dao::filtered};

/// The queues of the scheduler : see [`Queue`] and [`cta_model::scheduler::summarize`].
#[admin_dao]
pub struct Queues;

/// Scheduler queue management.
#[py_dao(QueueDao)]
#[bon]
impl Queues {
    /// The queues, optionally those of one direction.
    #[builder]
    pub async fn list(
        &self,
        /// Only the archive or the retrieve queues
        request_type: Option<RequestType>,
    ) -> Result<AdminStream<Queue>, AdminError> {
        let queues = self.client.stream_as(ShowQueues::default()).await?;
        Ok(match request_type {
            // `showqueues` has no filter: the direction is checked on the client side
            Some(request_type) => filtered(queues, move |queue: &Queue| {
                queue.request_type == request_type
            }),
            None => queues,
        })
    }
}
