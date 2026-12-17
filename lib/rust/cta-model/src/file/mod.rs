// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Archived files: their copies on tape, their disk-side metadata and checksums, and the recycle bin of the deleted
//! copies

use std::fmt;

use cta_protobuf::cta::{admin::TapeFileLsItem, common};
use serde::Serialize;

use crate::{ConversionError, Keyed, PyModel, convert::required};

mod archive;
mod checksum;
mod disk;
mod recycle_bin;
mod tape;
#[cfg(test)]
mod tests;

pub use archive::ArchiveFile;
#[cfg(feature = "python")]
pub use archive::PyArchiveFile;
#[cfg(feature = "python")]
pub use checksum::PyChecksum;
pub use checksum::{
    Checksum, ChecksumAlgorithm, ChecksumAlgorithmError, HexBytes, HexDecodeError,
    hex_to_byte_array,
};
pub use disk::DiskFile;
#[cfg(feature = "python")]
pub use disk::PyDiskFile;
#[cfg(feature = "python")]
pub use recycle_bin::PyRecycleBinTapeFile;
pub use recycle_bin::RecycleBinTapeFile;
#[cfg(feature = "python")]
pub use tape::PyTapeFile;
pub use tape::TapeFile;

/// Owner (user/group) of a namespace entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, PyModel)]
#[model(frozen)]
pub struct Owner {
    /// User ID
    pub uid: u32,
    /// Group ID
    pub gid: u32,
}

impl Owner {
    /// The owner with user ID `uid` and group ID `gid`.
    #[must_use]
    pub fn new(uid: u32, gid: u32) -> Self {
        Self { uid, gid }
    }
}

impl From<common::OwnerId> for Owner {
    fn from(value: common::OwnerId) -> Self {
        Owner::new(value.uid, value.gid)
    }
}

/// A copy of an archived file on tape, with the disk-side metadata of the file.
///
/// Identified by its archive file, tape and position on the tape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Keyed, PyModel)]
#[key(nested(archive_file), nested(tape_file))]
pub struct File {
    /// The archive file metadata
    pub archive_file: ArchiveFile,
    /// The tape copy metadata
    pub tape_file: TapeFile,
    /// The disk-side file metadata
    pub disk_file: DiskFile,
}

impl TryFrom<TapeFileLsItem> for File {
    type Error = ConversionError;

    fn try_from(val: TapeFileLsItem) -> Result<Self, Self::Error> {
        const RECORD: &str = "TapeFileLsItem";
        Ok(File {
            archive_file: required(RECORD, "af", val.af)?.try_into()?,
            tape_file: required(RECORD, "tf", val.tf)?.into(),
            disk_file: required(RECORD, "df", val.df)?.try_into()?,
        })
    }
}

/// How to designate an archived file: by its archive file ID, or by its disk file ID on a disk instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FileId {
    /// The archive file ID
    Archive(u64),
    /// The disk file ID on a disk instance
    Disk {
        /// The disk file ID
        disk_file_id: String,
        /// The disk instance
        disk_instance_name: String,
    },
}

impl FileId {
    /// A file designated by its disk file ID on a disk instance.
    pub fn disk(disk_file_id: impl Into<String>, disk_instance_name: impl Into<String>) -> Self {
        Self::Disk {
            disk_file_id: disk_file_id.into(),
            disk_instance_name: disk_instance_name.into(),
        }
    }

    /// The archive file ID, for [`FileId::Archive`].
    #[must_use]
    pub fn archive_id(&self) -> Option<u64> {
        match self {
            Self::Archive(id) => Some(*id),
            Self::Disk { .. } => None,
        }
    }

    /// The disk file ID, for [`FileId::Disk`].
    #[must_use]
    pub fn disk_file_id(&self) -> Option<String> {
        match self {
            Self::Archive(_) => None,
            Self::Disk { disk_file_id, .. } => Some(disk_file_id.clone()),
        }
    }

    /// The disk instance, for [`FileId::Disk`].
    #[must_use]
    pub fn disk_instance_name(&self) -> Option<String> {
        match self {
            Self::Archive(_) => None,
            Self::Disk {
                disk_instance_name, ..
            } => Some(disk_instance_name.clone()),
        }
    }
}

impl From<u64> for FileId {
    fn from(archive_id: u64) -> Self {
        Self::Archive(archive_id)
    }
}

impl fmt::Display for FileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Archive(id) => write!(f, "{id}"),
            Self::Disk {
                disk_file_id,
                disk_instance_name,
            } => write!(f, "{disk_file_id}@{disk_instance_name}"),
        }
    }
}
