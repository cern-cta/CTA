// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The hardware: tape drives, and the logical and physical libraries they are in

mod drive;
mod logical;
mod mount_type;
mod physical;
mod state;
#[cfg(test)]
mod tests;

pub use drive::{Drive, DriveMetadata, DriveOperatingState, TapeSession, TapeSessionState};
#[cfg(feature = "python")]
pub use drive::{PyDrive, PyDriveMetadata, PyTapeSession};
pub use logical::LogicalLibrary;
#[cfg(feature = "python")]
pub use logical::PyLogicalLibrary;
pub use mount_type::MountType;
pub use physical::PhysicalLibrary;
#[cfg(feature = "python")]
pub use physical::PyPhysicalLibrary;
pub use state::LibraryState;
