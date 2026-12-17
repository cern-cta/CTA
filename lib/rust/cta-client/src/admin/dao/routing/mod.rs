// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Storage classes, archive routes, mount policies and mount rules

mod activity_mount_rule;
mod archive_route;
mod group_mount_rule;
mod mount_policy;
mod storage_class;
#[cfg(test)]
mod tests;
mod user_mount_rule;

pub use activity_mount_rule::ActivityMountRules;
#[cfg(feature = "python")]
pub use activity_mount_rule::PyActivityMountRuleDao;
pub use archive_route::ArchiveRoutes;
#[cfg(feature = "python")]
pub use archive_route::PyArchiveRouteDao;
pub use group_mount_rule::GroupMountRules;
#[cfg(feature = "python")]
pub use group_mount_rule::PyGroupMountRuleDao;
pub use mount_policy::MountPolicies;
#[cfg(feature = "python")]
pub use mount_policy::PyMountPolicyDao;
#[cfg(feature = "python")]
pub use storage_class::PyStorageClassDao;
pub use storage_class::StorageClasses;
#[cfg(feature = "python")]
pub use user_mount_rule::PyUserMountRuleDao;
pub use user_mount_rule::UserMountRules;
