// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Drives, logical and physical libraries

mod drive;
mod logical;
mod physical;
#[cfg(test)]
mod tests;

pub use drive::Drives;
#[cfg(feature = "python")]
pub use drive::PyDriveDao;
pub use logical::LogicalLibraries;
#[cfg(feature = "python")]
pub use logical::PyLogicalLibraryDao;
pub use physical::PhysicalLibraries;
#[cfg(feature = "python")]
pub use physical::PyPhysicalLibraryDao;
