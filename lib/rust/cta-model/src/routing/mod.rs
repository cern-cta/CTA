// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! How files reach tape and when tapes are mounted: storage classes, archive routes, mount policies and the rules
//! assigning them to requesters

mod activity_mount_rule;
mod archive_route;
mod group_mount_rule;
mod mount_policy;
mod storage_class;
#[cfg(test)]
mod tests;
mod user_mount_rule;

pub use activity_mount_rule::ActivityMountRule;
#[cfg(feature = "python")]
pub use activity_mount_rule::PyActivityMountRule;
#[cfg(feature = "python")]
pub use archive_route::PyArchiveRoute;
pub use archive_route::{ArchiveRoute, ArchiveRouteType};
pub use group_mount_rule::GroupMountRule;
#[cfg(feature = "python")]
pub use group_mount_rule::PyGroupMountRule;
pub use mount_policy::MountPolicy;
#[cfg(feature = "python")]
pub use mount_policy::PyMountPolicy;
#[cfg(feature = "python")]
pub use storage_class::PyStorageClass;
pub use storage_class::StorageClass;
#[cfg(feature = "python")]
pub use user_mount_rule::PyUserMountRule;
pub use user_mount_rule::UserMountRule;
