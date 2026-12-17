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
        admin::dao::{
            PyActivityMountRuleDao, PyAdminUserDao, PyArchiveRouteDao, PyDiskInstanceDao,
            PyDiskInstanceSpaceDao, PyDiskSystemDao, PyDriveDao, PyFailedRequestDao,
            PyGroupMountRuleDao, PyLogicalLibraryDao, PyMediaTypeDao, PyMountPolicyDao,
            PyPhysicalLibraryDao, PyQueueDao, PyRecycleBinTapeFileDao, PyRepackQueueDao,
            PyStorageClassDao, PyTapeDao, PyTapeFileDao, PyTapePoolDao, PyUserMountRuleDao,
            PyVirtualOrganizationDao,
        },
        python::{PyAdminClient, PyWorkflowClient, check_health},
    };
    #[pymodule_export]
    use cta_model::{
        PyEntryLog, PyMetadata,
        admin::{PyAdminUser, PyComponentVersion, PyCtaVersion, PyVirtualOrganization},
        disk::{PyDiskInstance, PyDiskInstanceSpace, PyDiskSystem},
        events::{
            PyArchive, PyCancelRetrieve, PyCreate, PyDelete, PyFileInfo, PyRequester, PyRetrieve,
        },
        file::{
            PyArchiveFile, PyChecksum, PyDiskFile, PyFile, PyOwner, PyRecycleBinTapeFile,
            PyTapeFile,
        },
        library::{PyDrive, PyDriveMetadata, PyLogicalLibrary, PyPhysicalLibrary, PyTapeSession},
        routing::{
            PyActivityMountRule, PyArchiveRoute, PyGroupMountRule, PyMountPolicy, PyStorageClass,
            PyUserMountRule,
        },
        scheduler::{
            PyFailedRequest, PyFailedRequestDiskFile, PyFailedRequestSummary, PyQueue,
            PyQueueSummary, PyRepackDestination, PyRepackQueue, PyRepackStartInfo,
            PyRepackStatistics, py_summarize,
        },
        tape::{
            PyMediaType, PyTape, PyTapeLog, PyTapeMetadata, PyTapePool, PyTapePoolStatistics,
            PyTapeStatistics, PyVerificationStatus,
        },
    };
    use cta_model::{
        file::ChecksumAlgorithm,
        library::{DriveOperatingState, LibraryState, MountType, TapeSessionState},
        python::{PyEnum, PyField},
        routing::ArchiveRouteType,
        scheduler::{GroupBy, OrderBy, RepackOperation, RepackState, RequestType},
        tape::{LabelFormat, TapeState},
    };
    use pyo3::prelude::*;

    /// Adds an enum, which is not a native class.
    fn add_enum<T: PyEnum>(module: &Bound<'_, PyModule>) -> PyResult<()> {
        module.add(T::NAME, T::class(module.py())?)
    }

    #[pymodule_init]
    fn init(module: &Bound<'_, PyModule>) -> PyResult<()> {
        add_enum::<ArchiveRouteType>(module)?;
        add_enum::<ChecksumAlgorithm>(module)?;
        add_enum::<DriveOperatingState>(module)?;
        add_enum::<LabelFormat>(module)?;
        add_enum::<LibraryState>(module)?;
        add_enum::<MountType>(module)?;
        add_enum::<RepackOperation>(module)?;
        add_enum::<RepackState>(module)?;
        add_enum::<RequestType>(module)?;
        add_enum::<TapeSessionState>(module)?;
        add_enum::<TapeState>(module)?;
        // string literals
        module.add("GroupBy", GroupBy::hint(module.py())?)?;
        module.add("OrderBy", OrderBy::hint(module.py())?)?;
        Ok(())
    }
}
