// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The time limits, with the clock of tokio paused: it only advances when everything is waiting.

use std::{future::pending, time::Duration};

use tokio::time::{Instant, sleep};
use tokio_stream::{Stream, StreamExt};
use tonic::Code;

use super::{IdleTimeout, within};
use crate::admin::AdminError;

const LIMIT: Duration = Duration::from_secs(10);

fn assert_expired<T>(result: Result<T, AdminError>) {
    let error = result.err().expect("the limit should be exceeded");
    assert!(matches!(error, AdminError::Transport(_)), "{error:?}");
    assert_eq!(
        error.status().map(tonic::Status::code),
        Some(Code::DeadlineExceeded)
    );
}

/// A stream giving an item after each of the `delays`, in seconds, then nothing more.
fn stream(delays: &'static [u64]) -> impl Stream<Item = Result<u64, AdminError>> + Unpin {
    Box::pin(
        tokio_stream::iter(delays)
            .then(|delay| async move {
                sleep(Duration::from_secs(*delay)).await;
                Ok(*delay)
            })
            .chain(tokio_stream::pending()),
    )
}

#[tokio::test(start_paused = true)]
async fn call_in_time() {
    let call = async {
        sleep(LIMIT / 2).await;
        Ok(3)
    };
    assert_eq!(within(Some(LIMIT), call).await.unwrap(), 3);
}

#[tokio::test(start_paused = true)]
async fn call_expires() {
    let start = Instant::now();
    assert_expired(within(Some(LIMIT), pending::<Result<(), _>>()).await);
    assert_eq!(start.elapsed().as_secs(), LIMIT.as_secs());
}

#[tokio::test(start_paused = true)]
async fn each_item_has_its_own_limit() {
    let mut stream = IdleTimeout::new(stream(&[9, 9, 9]), Some(LIMIT));
    for _ in 0..3 {
        assert_eq!(stream.next().await.unwrap().unwrap(), 9);
    }
    assert_expired(stream.next().await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn time_between_the_requests_does_not_count() {
    let mut stream = IdleTimeout::new(stream(&[1, 9]), Some(LIMIT));
    stream.next().await.unwrap().unwrap();
    sleep(LIMIT * 5).await;
    assert_eq!(stream.next().await.unwrap().unwrap(), 9);
}

#[tokio::test(start_paused = true)]
async fn no_limit() {
    let mut stream = IdleTimeout::new(stream(&[100_000]), None);
    assert_eq!(stream.next().await.unwrap().unwrap(), 100_000);
}
