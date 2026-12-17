// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The time limits of the admin commands.

use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use tokio::time::{Sleep, sleep, timeout};
use tokio_stream::Stream;

use super::AdminError;

/// The error of a command which took more than `limit`.
fn expired(limit: Duration) -> AdminError {
    tonic::Status::deadline_exceeded(format!("no answer from the frontend after {limit:?}")).into()
}

/// The result of `call`, which must come within `limit`.
pub(super) async fn within<T>(
    limit: Option<Duration>,
    call: impl Future<Output = Result<T, AdminError>>,
) -> Result<T, AdminError> {
    match limit {
        Some(limit) => timeout(limit, call)
            .await
            .unwrap_or_else(|_| Err(expired(limit))),
        None => call.await,
    }
}

/// The items of a stream, with a timeout for each one.
pub(super) struct IdleTimeout<S> {
    inner: S,
    limit: Option<Duration>,
    waiting: Option<Pin<Box<Sleep>>>,
}

impl<S> IdleTimeout<S> {
    pub(super) fn new(inner: S, limit: Option<Duration>) -> Self {
        Self {
            inner,
            limit,
            waiting: None,
        }
    }
}

impl<T, S: Stream<Item = Result<T, AdminError>> + Unpin> Stream for IdleTimeout<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Poll::Ready(item) = Pin::new(&mut self.inner).poll_next(cx) {
            self.waiting = None;
            return Poll::Ready(item);
        }
        let Some(limit) = self.limit else {
            return Poll::Pending;
        };
        let waiting = self.waiting.get_or_insert_with(|| Box::pin(sleep(limit)));
        if waiting.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        self.waiting = None;
        Poll::Ready(Some(Err(expired(limit))))
    }
}

#[cfg(test)]
mod tests;
