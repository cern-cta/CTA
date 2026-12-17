// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Deleted files kept in the recycle bin

use bon::bon;
use cta_client_macros::{admin_dao, py_dao};
use cta_model::file::{File, FileId, RecycleBinTapeFile};
#[cfg(feature = "python")]
use cta_model::python::into_py;
use jiff::Timestamp;
#[cfg(feature = "python")]
use pyo3::{prelude::*, types::PyTuple};

use crate::admin::{
    AdminError, AdminStream,
    commands::recycle_tape_file,
    dao::{at_least_one, exactly_one},
};
#[cfg(feature = "python")]
use crate::python;

/// Deleted files kept in the recycle bin: see [`RecycleBinTapeFile`].
#[admin_dao]
pub struct RecycleBinTapeFiles;

/// Recycle bin management.
#[py_dao(RecycleBinTapeFileDao, skip(get_all_copies, get))]
#[bon]
impl RecycleBinTapeFiles {
    /// All the deleted tape copies of a file.
    pub async fn get_all_copies(
        &self,
        id: impl Into<FileId>,
    ) -> Result<Vec<RecycleBinTapeFile>, AdminError> {
        let id = id.into();
        let cmd = recycle_tape_file::Ls::builder()
            .maybe_archive_file_id(id.archive_id())
            .maybe_disk_file_id(id.disk_file_id())
            .maybe_disk_instance_name(id.disk_instance_name())
            .build();
        at_least_one(
            self.client.stream_as(cmd).await?,
            "recycle bin tape file",
            &id,
        )
        .await
    }

    /// The deleted copy of a file on the tape `vid`.
    pub async fn get(
        &self,
        id: impl Into<FileId>,
        vid: &str,
    ) -> Result<RecycleBinTapeFile, AdminError> {
        let id = id.into();
        let cmd = recycle_tape_file::Ls::builder()
            .maybe_archive_file_id(id.archive_id())
            .maybe_disk_file_id(id.disk_file_id())
            .maybe_disk_instance_name(id.disk_instance_name())
            .vid(vid)
            .build();
        exactly_one(
            self.client.stream_as(cmd).await?,
            "recycle bin tape file",
            format!("{id} on {vid}"),
        )
        .await
    }

    /// The deleted files matching the filters.
    #[builder]
    pub async fn list(
        &self,
        /// The files deleted from this tape
        #[builder(into)]
        vid: Option<String>,
        /// The file with this archive file ID
        archive_id: Option<u64>,
        /// The copies with this copy number
        copy_number: Option<u32>,
        /// The files with these disk file IDs (of every disk instance, without `disk_instance_name`)
        disk_file_ids: Option<Vec<String>>,
        /// The files of this disk instance
        #[builder(into)]
        disk_instance_name: Option<String>,
        /// The files of this virtual organization
        #[builder(into)]
        virtual_organization_name: Option<String>,
        /// The files deleted at or after this time
        min_deletion_time: Option<Timestamp>,
        /// The files deleted at or before this time
        max_deletion_time: Option<Timestamp>,
    ) -> Result<AdminStream<RecycleBinTapeFile>, AdminError> {
        let cmd = recycle_tape_file::Ls::builder()
            .maybe_vid(vid)
            .maybe_archive_file_id(archive_id)
            .maybe_copy_number(copy_number)
            .maybe_disk_file_ids(disk_file_ids)
            .maybe_disk_instance_name(disk_instance_name)
            .maybe_virtual_organization_name(virtual_organization_name)
            .maybe_min_deletion_time(min_deletion_time)
            .maybe_max_deletion_time(max_deletion_time)
            .build();
        self.client.stream_as(cmd).await
    }

    /// Restores a deleted tape copy in the catalogue, returning the message of the frontend.
    ///
    /// The copy is identified by the tape, disk instance, archive file ID and copy number of `file`; it is attached
    /// to `file.disk_file.id`, so callers that recreated the disk file must set it to the new ID first.
    pub async fn restore(&self, file: &File) -> Result<String, AdminError> {
        let cmd = recycle_tape_file::Restore::builder()
            .vid(&file.tape_file.vid)
            .disk_instance_name(&file.disk_file.disk_instance_name)
            .disk_file_id(&file.disk_file.id)
            .archive_file_id(file.archive_file.archive_id)
            .copy_number(file.tape_file.copy_number)
            .build();
        Ok(self.client.unary(cmd).await?.message_txt)
    }
}

/// The methods designating a file by its archive file ID, or by its disk file ID and its disk instance.
#[cfg(feature = "python")]
#[::pyo3::pymethods]
impl PyRecycleBinTapeFileDao {
    /// All the deleted tape copies of a file.
    #[pyo3(signature = (*file_id), text_signature = "($self, *file_id)")]
    fn get_all_copies<'py>(
        &self,
        py: Python<'py>,
        file_id: &Bound<'py, PyTuple>,
    ) -> PyResult<Bound<'py, PyTuple>> {
        let id = python::file_id(file_id)?;
        let copies = python::run(py, &self.connection, async |client| {
            client.recycle_bin_tape_files().get_all_copies(id).await
        })?;
        let copies = copies
            .into_iter()
            .map(|copy| into_py(py, copy))
            .collect::<PyResult<Vec<_>>>()?;
        PyTuple::new(py, copies)
    }

    /// The deleted copy of a file on the tape `vid`.
    #[pyo3(signature = (*file_id, vid), text_signature = "($self, *file_id, vid)")]
    fn get(&self, py: Python<'_>, file_id: &Bound<'_, PyTuple>, vid: &str) -> PyResult<Py<PyAny>> {
        let id = python::file_id(file_id)?;
        let copy = python::run(py, &self.connection, async |client| {
            client.recycle_bin_tape_files().get(id, vid).await
        })?;
        into_py(py, copy)
    }
}
