// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! What a drive has mounted a tape for

use cta_protobuf::cta::admin::MountType as ProtoMountType;
use serde::Serialize;
use strum::{Display, EnumString, IntoStaticStr};

use crate::{ConversionError, PyModel};

/// What a drive has mounted a tape for: writing to it, reading from it, or labeling it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Display, EnumString, IntoStaticStr, PyModel,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MountType {
    /// Data is written to tape
    Archive,
    /// Data is read from tape
    Retrieve,
    /// The tape is labeled
    Label,
}

impl MountType {
    /// The mount type of a drive, `None` when nothing is mounted.
    pub(crate) fn convert(
        field: &'static str,
        value: ProtoMountType,
    ) -> Result<Option<Self>, ConversionError> {
        Ok(Some(match value {
            ProtoMountType::NoMount => return Ok(None),
            ProtoMountType::ArchiveForUser
            | ProtoMountType::ArchiveForRepack
            | ProtoMountType::ArchiveAllTypes => Self::Archive,
            ProtoMountType::Retrieve => Self::Retrieve,
            ProtoMountType::Label => Self::Label,
            ProtoMountType::UnknownMountType => {
                return Err(ConversionError::invalid_value(field, value.as_str_name()));
            }
        }))
    }
}
