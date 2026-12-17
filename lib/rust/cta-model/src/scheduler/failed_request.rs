// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Requests the scheduler gave up on

use cta_protobuf::cta::{
    admin::{FailedRequestLsItem, FailedRequestLsSummary},
    common,
};
use serde::Serialize;

use crate::{
    ConversionError, Keyed, PyModel,
    convert::required,
    file::{ArchiveFile, TapeFile},
    scheduler::RequestType,
};

/// An archive or retrieve request that failed for good.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Keyed, PyModel)]
#[key(id)]
pub struct FailedRequest {
    /// Identifier of the request in the scheduler (its address in the object store)
    pub id: String,
    /// Direction of the transfer
    pub request_type: RequestType,
    /// User who made the request
    pub requester_name: String,
    /// Group of the user
    pub requester_group: String,
    /// The archived file
    pub archive_file: ArchiveFile,
    /// The disk-side metadata of the file
    pub disk_file: FailedRequestDiskFile,
    /// The tape copy concerned, when the request is for a file on tape
    pub tape_file: Option<TapeFile>,
    /// Tape pool the file is archived to (archive requests)
    pub tape_pool_name: String,
    /// Number of attempts
    pub total_retries: u32,
    /// Error messages of the attempts (`failedrequest ls --log`)
    pub logs: Vec<String>,
}

impl TryFrom<FailedRequestLsItem> for FailedRequest {
    type Error = ConversionError;

    fn try_from(item: FailedRequestLsItem) -> Result<Self, Self::Error> {
        const RECORD: &str = "FailedRequestLsItem";
        let request_type = RequestType::convert("request_type", item.request_type())?;
        let requester = required(RECORD, "requester", item.requester)?;
        let af = required(RECORD, "af", item.af)?;
        let archive_file = ArchiveFile::from_common(&af)?;
        let common::ArchiveFile {
            disk_instance,
            disk_id,
            df,
            ..
        } = af;
        let disk_file = FailedRequestDiskFile {
            disk_instance_name: disk_instance,
            id: disk_id,
            path: df.unwrap_or_default().path,
        };
        let copy_number = u32::try_from(item.copy_nb)
            .map_err(|_| ConversionError::invalid_value("copy_nb", item.copy_nb))?;
        Ok(Self {
            id: item.object_id,
            request_type,
            requester_name: requester.username,
            requester_group: requester.groupname,
            archive_file,
            disk_file,
            tape_file: item
                .tf
                .filter(|tf| !tf.vid.is_empty())
                .map(|tf| TapeFile::from_common(tf, copy_number)),
            tape_pool_name: item.tapepool,
            total_retries: item.totalretries,
            logs: item.failurelogs,
        })
    }
}

/// The disk file of a failed request, as the scheduler reports it.
///
/// Unlike a [`DiskFile`](crate::file::DiskFile) of the catalogue it has no owner. Its fields are empty when the
/// scheduler records no value for them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, PyModel)]
#[model(frozen)]
pub struct FailedRequestDiskFile {
    /// The disk storage instance (e.g. EOS instance)
    pub disk_instance_name: String,
    /// The disk file identifier on the storage system
    pub id: String,
    /// The full file path in the namespace
    pub path: String,
}

/// The failed requests of one direction, counted (`failedrequest ls --summary`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, PyModel)]
pub struct FailedRequestSummary {
    /// Direction of the transfers
    pub request_type: RequestType,
    /// Number of failed requests
    pub total_file_count: u64,
    /// Bytes of the failed requests
    #[model(unit = Byte)]
    pub total_byte_count: u64,
    /// Scheduler backend holding the requests
    pub scheduler_backend_name: String,
}

impl TryFrom<FailedRequestLsSummary> for FailedRequestSummary {
    type Error = ConversionError;

    fn try_from(item: FailedRequestLsSummary) -> Result<Self, Self::Error> {
        Ok(Self {
            request_type: RequestType::convert("request_type", item.request_type())?,
            total_file_count: item.total_files,
            total_byte_count: item.total_size,
            scheduler_backend_name: item.scheduler_backend_name,
        })
    }
}
