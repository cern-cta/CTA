// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The direction of a request, shared by the queues and the failed requests

use cta_protobuf::cta::admin::{MountType as ProtoMountType, RequestType as ProtoRequestType};
use serde::Serialize;
use strum::{Display, EnumString, IntoStaticStr};

use crate::{ConversionError, PyModel};

/// The direction of a request: writing to tape or reading from it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Display, EnumString, IntoStaticStr, PyModel,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RequestType {
    /// Data is written to tape
    Archive,
    /// Data is read from tape
    Retrieve,
}

impl RequestType {
    /// The type of a failed request; the `TOTAL` pseudo-type of the summaries has none.
    pub(crate) fn convert(
        field: &'static str,
        value: ProtoRequestType,
    ) -> Result<Self, ConversionError> {
        match value {
            ProtoRequestType::ArchiveRequest => Ok(Self::Archive),
            ProtoRequestType::RetrieveRequest => Ok(Self::Retrieve),
            ProtoRequestType::Total => {
                Err(ConversionError::invalid_value(field, value.as_str_name()))
            }
        }
    }

    /// The type of the requests of a queue, which `showqueues` reports as a mount type.
    pub(crate) fn from_mount_type(
        field: &'static str,
        value: ProtoMountType,
    ) -> Result<Self, ConversionError> {
        match value {
            ProtoMountType::ArchiveForUser
            | ProtoMountType::ArchiveForRepack
            | ProtoMountType::ArchiveAllTypes => Ok(Self::Archive),
            ProtoMountType::Retrieve => Ok(Self::Retrieve),
            ProtoMountType::NoMount | ProtoMountType::Label | ProtoMountType::UnknownMountType => {
                Err(ConversionError::invalid_value(field, value.as_str_name()))
            }
        }
    }
}
