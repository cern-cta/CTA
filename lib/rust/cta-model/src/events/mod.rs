// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Workflow events: notifications from disk systems
//!
//! Each event is a struct ([`Create`], [`Archive`], [`Retrieve`], [`CancelRetrieve`], [`Delete`]) describing the
//! file ([`FileInfo`]) and the user ([`Requester`]). [`validate`](Archive::validate) checks what the workflow API
//! would reject before processing the event ([`InvalidEvent`]). Each event is encoded as the protobuf
//! [`Notification`](cta_protobuf::cta::eos::Notification) of the workflow API ([`Event::notification`], validating
//! it first); sending it, to the RPC of its event type, is done by `cta-client`.

use std::collections::BTreeMap;

use crate::{
    PyModel,
    file::{Checksum, Owner},
};

mod notification;

pub use notification::{Event, REQUESTER_INSTANCE};

/// What the events say about the file they are about.
#[derive(Debug, Clone, Default, PartialEq, Eq, bon::Builder, PyModel)]
#[model(module = "cta.sdk.models.workflow")]
pub struct FileInfo {
    /// CTA archive file ID
    #[model(default)]
    pub archive_id: Option<u64>,
    /// Disk file ID (for EOS, the file ID in decimal)
    #[builder(into)]
    #[model(default)]
    pub disk_file_id: Option<String>,
    /// Logical path of the file
    #[builder(into)]
    #[model(default)]
    pub path: Option<String>,
    /// Owner of the file
    #[model(default)]
    pub owner: Option<Owner>,
    /// Size in bytes
    #[model(default)]
    pub size: Option<u64>,
    /// Checksums of the file, with their value most significant byte first
    #[builder(default)]
    #[model(default)]
    pub checksums: Vec<Checksum>,
    /// Extended attributes
    #[builder(default)]
    #[model(default)]
    pub xattr: BTreeMap<String, String>,
}

impl FileInfo {
    fn validate_archive_id(&self) -> Result<(), InvalidEvent> {
        match self.archive_id {
            Some(id) if id != 0 => Ok(()),
            _ => Err(InvalidEvent::MissingArchiveFileId),
        }
    }
}

/// The user on whose behalf an event is sent.
#[derive(Debug, Clone, PartialEq, Eq, PyModel)]
#[model(module = "cta.sdk.models.workflow")]
pub struct Requester {
    /// User name
    pub user_name: String,
    /// Group name
    pub group_name: String,
}

impl Requester {
    /// The user `user_name` of the group `group_name`.
    pub fn new(user_name: impl Into<String>, group_name: impl Into<String>) -> Self {
        Self {
            user_name: user_name.into(),
            group_name: group_name.into(),
        }
    }
}

/// A file is being created (EOS: `CREATE`): CTA allocates its archive file ID.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder, PyModel)]
#[model(module = "cta.sdk.models.workflow")]
#[builder(on(String, into))]
pub struct Create {
    /// The file
    pub file: FileInfo,
    /// Storage class of the file
    pub storage_class_name: String,
    /// The user creating the file
    pub requester: Requester,
}

impl Create {
    /// Checks what the workflow API would reject before processing the event: nothing for a `Create`.
    ///
    /// # Errors
    ///
    /// None, kept for symmetry with the other events.
    pub fn validate(&self) -> Result<(), InvalidEvent> {
        Ok(())
    }
}

/// A file has been written and closed (EOS: `CLOSEW`): CTA queues its archival.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder, PyModel)]
#[model(module = "cta.sdk.models.workflow")]
#[builder(on(String, into))]
pub struct Archive {
    /// The file
    pub file: FileInfo,
    /// Storage class of the file (required)
    pub storage_class_name: String,
    /// The user archiving the file
    pub requester: Requester,
    /// URL of the disk instance to read the file from
    #[model(default)]
    pub service_url: Option<String>,
    /// URL to report the archival to
    #[model(default)]
    pub report_url: Option<String>,
    /// URL to report a failed archival to
    #[model(default)]
    pub error_report_url: Option<String>,
}

impl Archive {
    /// Checks what the workflow API would reject before processing the event.
    ///
    /// # Errors
    ///
    /// [`InvalidEvent::MissingStorageClass`] if the storage class is empty.
    pub fn validate(&self) -> Result<(), InvalidEvent> {
        if self.storage_class_name.is_empty() {
            return Err(InvalidEvent::MissingStorageClass);
        }
        Ok(())
    }
}

/// A file is to be retrieved from tape (EOS: `PREPARE`).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder, PyModel)]
#[model(module = "cta.sdk.models.workflow")]
#[builder(on(String, into))]
pub struct Retrieve {
    /// The file (`archive_id` required)
    pub file: FileInfo,
    /// The user retrieving the file
    pub requester: Requester,
    /// URL to write the file to
    pub dst_url: String,
    /// Only retrieve from this tape (for files with several tape copies)
    #[model(default)]
    pub vid: Option<String>,
    /// Read the file from tape without writing it to disk
    #[builder(default)]
    #[model(default)]
    pub verify_only: bool,
    /// URL of the disk instance
    #[model(default)]
    pub service_url: Option<String>,
    /// URL to report a failed retrieval to
    #[model(default)]
    pub error_report_url: Option<String>,
}

impl Retrieve {
    /// Checks what the workflow API would reject before processing the event.
    ///
    /// # Errors
    ///
    /// [`InvalidEvent::MissingArchiveFileId`] if the file has no archive file ID (or 0).
    pub fn validate(&self) -> Result<(), InvalidEvent> {
        self.file.validate_archive_id()
    }
}

/// A queued retrieval is canceled (EOS: `ABORT_PREPARE`).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder, PyModel)]
#[model(module = "cta.sdk.models.workflow")]
#[builder(on(String, into))]
pub struct CancelRetrieve {
    /// The file (`archive_id` required)
    pub file: FileInfo,
    /// The user canceling the retrieval
    pub requester: Requester,
    /// Identifier of the queued retrieve request, as returned when the [`Retrieve`] was sent
    pub request_objectstore_id: String,
}

impl CancelRetrieve {
    /// Checks what the workflow API would reject before processing the event.
    ///
    /// # Errors
    ///
    /// [`InvalidEvent::MissingArchiveFileId`] if the file has no archive file ID (or 0).
    pub fn validate(&self) -> Result<(), InvalidEvent> {
        self.file.validate_archive_id()
    }
}

/// A file has been deleted (EOS: `DELETE`).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder, PyModel)]
#[model(module = "cta.sdk.models.workflow")]
pub struct Delete {
    /// The file (`archive_id` required)
    pub file: FileInfo,
    /// The user deleting the file
    pub requester: Requester,
}

impl Delete {
    /// Checks what the workflow API would reject before processing the event.
    ///
    /// # Errors
    ///
    /// [`InvalidEvent::MissingArchiveFileId`] if the file has no archive file ID (or 0).
    pub fn validate(&self) -> Result<(), InvalidEvent> {
        self.file.validate_archive_id()
    }
}

/// A workflow event the workflow API would reject before processing it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidEvent {
    /// An `Archive` event without a storage class
    #[error("the storage class is not set")]
    MissingStorageClass,
    /// A `Retrieve`, `CancelRetrieve` or `Delete` event without an archive file ID (or with 0)
    #[error("the archive file ID is not set")]
    MissingArchiveFileId,
}

#[cfg(test)]
mod tests;
