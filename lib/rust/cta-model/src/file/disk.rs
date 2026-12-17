// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The disk-side metadata of archived files

use cta_protobuf::cta::admin::tape_file_ls_item;
use serde::Serialize;

use crate::{ConversionError, Keyed, PyModel, convert::required, file::Owner};

/// A disk file as known to the CTA catalogue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Keyed, PyModel)]
#[key(id, disk_instance_name)]
pub struct DiskFile {
    /// The disk file identifier on the storage system
    pub id: String,
    /// The disk storage instance (e.g. EOS instance)
    pub disk_instance_name: String,
    /// The full file path in the namespace
    pub path: String,
    /// The file owner (user/group)
    pub owner: Owner,
}

impl TryFrom<tape_file_ls_item::DiskFile> for DiskFile {
    type Error = ConversionError;

    fn try_from(val: tape_file_ls_item::DiskFile) -> Result<Self, Self::Error> {
        Ok(DiskFile {
            id: val.disk_id,
            disk_instance_name: val.disk_instance,
            // The catalogue requires the owner of every archived file.
            owner: required("TapeFileLsItem.df", "owner_id", val.owner_id)?.into(),
            path: val.path,
        })
    }
}
