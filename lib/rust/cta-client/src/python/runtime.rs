// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Running the asynchronous calls of `cta-client` from synchronous Python code.

use std::{
    mem, process,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use pyo3::prelude::*;
use tokio::runtime::{Builder, Runtime};

/// How often a pending call checks for signals, so that Ctrl-C interrupts it
const SIGNAL_CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// A value tied to the process which created it: a forked child starts again without it.
///
/// The threads and the connections of the parent do not exist in the child. The value is leaked there rather than
/// dropped, as dropping it would wait for these threads or write to the sockets shared with the parent.
pub(crate) struct PerProcess<T>(Mutex<Option<(u32, T)>>);

impl<T: Clone> PerProcess<T> {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(None))
    }

    pub(crate) fn get(&self) -> Option<T> {
        let mut slot = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match &*slot {
            Some((pid, value)) if *pid == process::id() => Some(value.clone()),
            Some(_) => {
                mem::forget(slot.take());
                None
            }
            None => None,
        }
    }

    /// Keeps `value`, unless another thread was faster: returns the value kept.
    pub(crate) fn get_or_set(&self, value: T) -> T {
        if let Some(existing) = self.get() {
            return existing;
        }
        let mut slot = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        slot.get_or_insert((process::id(), value)).1.clone()
    }
}

static RUNTIME: PerProcess<Arc<Runtime>> = PerProcess::new();

/// The runtime shared by all the clients, started on first use.
fn runtime() -> PyResult<Arc<Runtime>> {
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let runtime = Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("cta-sdk")
        .enable_all()
        .build()?;
    Ok(RUNTIME.get_or_set(Arc::new(runtime)))
}

/// Waits for `call`, letting the other Python threads run and the signal handlers interrupt it.
pub(crate) fn wait<T: Send>(
    py: Python<'_>,
    call: impl Future<Output = PyResult<T>> + Send,
) -> PyResult<T> {
    let runtime = runtime()?;
    py.detach(|| {
        runtime.block_on(async {
            tokio::pin!(call);
            loop {
                tokio::select! {
                    biased;
                    result = &mut call => return result,
                    () = tokio::time::sleep(SIGNAL_CHECK_INTERVAL) => {
                        Python::attach(|py| py.check_signals())?;
                    }
                }
            }
        })
    })
}
