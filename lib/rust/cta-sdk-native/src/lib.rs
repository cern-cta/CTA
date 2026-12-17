// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

use pyo3::prelude::*;

/// Native implementation of the CTA SDK: the models, and the client of the admin API.
#[pymodule]
mod _native {
    #[pymodule_export]
    use cta_client::{
        admin::dao::{PyTapeDao, PyTapePoolDao},
        python::PyAdminClient,
    };
    #[pymodule_export]
    use cta_model::{
        PyEntryLog, PyMetadata,
        admin::{PyComponentVersion, PyCtaVersion},
        tape::{
            PyTape, PyTapeLog, PyTapeMetadata, PyTapePool, PyTapePoolStatistics, PyTapeStatistics,
            PyVerificationStatus,
        },
    };
    use cta_model::{
        python::PyEnum,
        tape::{LabelFormat, TapeState},
    };
    use pyo3::prelude::*;

    /// Adds the enums, which are not native classes.
    #[pymodule_init]
    fn init(module: &Bound<'_, PyModule>) -> PyResult<()> {
        module.add(LabelFormat::NAME, LabelFormat::class(module.py())?)?;
        module.add(TapeState::NAME, TapeState::class(module.py())?)
    }
}
