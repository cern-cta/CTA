// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Logging with the `logging` module of Python, as `cta.sdk`.

use pyo3::{exceptions::PyKeyboardInterrupt, prelude::*};

use crate::admin::Logger;

/// The logger of the admin commands
pub(crate) const LOGGER: Logger = Logger {
    enabled: debug_enabled,
    debug,
};

/// The `DEBUG` level of `logging`
const DEBUG: u8 = 10;

fn logger(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    py.import("logging")?
        .call_method1("getLogger", ("cta.sdk",))
}

/// Logs a warning.
pub(crate) fn warning(message: &str) -> PyResult<()> {
    Python::attach(|py| {
        logger(py)?.call_method1("warning", ("%s", message))?;
        Ok(())
    })
}

/// Whether the debug messages are logged.
pub(crate) fn debug_enabled() -> bool {
    Python::try_attach(|py| {
        logger(py)
            .and_then(|logger| logger.call_method1("isEnabledFor", (DEBUG,)))
            .and_then(|enabled| enabled.is_truthy())
            .unwrap_or_else(|error| {
                report(py, error);
                false
            })
    })
    .unwrap_or(false)
}

/// Logs a debug message. It can be called while a call is dropped, so it does not fail: a problem is only reported.
pub(crate) fn debug(message: &str) {
    log("debug", message);
}

/// Logs a warning of the connection. Like [`debug`], it does not fail.
pub(crate) fn connection_warning(message: &str) {
    log("warning", message);
}

/// Logs `message` with the `method` of the logger, which names the level.
fn log(method: &str, message: &str) {
    Python::try_attach(|py| {
        if let Err(error) =
            logger(py).and_then(|logger| logger.call_method1(method, ("%s", message)))
        {
            report(py, error);
        }
    });
}

fn report(py: Python<'_>, error: PyErr) {
    if error.is_instance_of::<PyKeyboardInterrupt>(py) {
        // Ctrl-C while logging: raised again by the next check of the signals
        let again = py
            .import("_thread")
            .and_then(|thread| thread.call_method0("interrupt_main"));
        if again.is_ok() {
            return;
        }
    }
    error.write_unraisable(py, None);
}
