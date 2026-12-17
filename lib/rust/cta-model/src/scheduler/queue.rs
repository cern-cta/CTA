// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The queues of the scheduler

use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

use cta_protobuf::cta::admin::ShowQueuesItem;
use jiff::Timestamp;
use serde::Serialize;
use strum::{Display, EnumString, IntoStaticStr, VariantNames};

#[cfg(feature = "python")]
use crate::python::{PyField, parse_literal};
use crate::{
    ConversionError, Keyed, PyModel,
    convert::{non_empty, optional_timestamp},
    scheduler::RequestType,
};

/// A queue of the scheduler: the pending requests for one tape pool (archives) or one tape (retrieves).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Keyed, PyModel)]
#[key(request_type, tape_pool_name, vid)]
pub struct Queue {
    /// Direction of the transfers
    pub request_type: RequestType,
    /// Tape pool the requests are for
    pub tape_pool_name: String,
    /// Tape the requests are for (retrieves only)
    pub vid: Option<String>,
    /// Virtual organization of the requests
    pub virtual_organization_name: String,
    /// Logical library of the tape (retrieves only)
    pub logical_library_name: String,
    /// Files queued
    pub queued_file_count: u64,
    /// Bytes queued
    #[model(unit = Byte)]
    pub queued_byte_count: u64,
    /// Age of the oldest request
    pub oldest_age: Duration,
    /// Highest priority among the mount policies of the requests
    pub priority: u64,
    /// Lowest minimum request age among the mount policies of the requests
    pub min_age: Duration,
    /// Drives currently mounted for this queue
    pub mount_count: u64,
    /// Files transferred by the current mounts
    pub transferred_file_count: u64,
    /// Bytes transferred by the current mounts
    #[model(unit = Byte)]
    pub transferred_byte_count: u64,
    /// Whether the queue waits for free space on disk
    pub is_sleeping_for_space: bool,
    /// When the queue started waiting for free space
    pub sleep_start_time: Option<Timestamp>,
    /// Scheduler backend holding the queue
    pub scheduler_backend_name: String,
    /// Files on the tapes of the pool (archives only)
    pub tapes_file_count: u64,
    /// Bytes on the tapes of the pool (archives only)
    #[model(unit = Byte)]
    pub tapes_byte_count: u64,
    /// Capacity of the tapes of the pool (archives only)
    #[model(unit = Byte)]
    pub tapes_capacity: u64,
}

impl TryFrom<ShowQueuesItem> for Queue {
    type Error = ConversionError;

    fn try_from(item: ShowQueuesItem) -> Result<Self, Self::Error> {
        Ok(Self {
            request_type: RequestType::from_mount_type("mount_type", item.mount_type())?,
            tape_pool_name: item.tapepool,
            vid: non_empty(item.vid),
            virtual_organization_name: item.vo,
            logical_library_name: item.logical_library,
            queued_file_count: item.queued_files,
            queued_byte_count: item.queued_bytes,
            oldest_age: Duration::from_secs(item.oldest_age),
            priority: item.priority,
            min_age: Duration::from_secs(item.min_age),
            mount_count: item.cur_mounts,
            transferred_file_count: item.cur_files,
            transferred_byte_count: item.cur_bytes,
            is_sleeping_for_space: item.sleeping_for_space,
            sleep_start_time: optional_timestamp("sleep_start_time", item.sleep_start_time)?,
            scheduler_backend_name: item.scheduler_backend_name,
            tapes_file_count: item.tapes_files,
            tapes_byte_count: item.tapes_bytes,
            tapes_capacity: item.tapes_capacity,
        })
    }
}

/// The field the queues are grouped by in a [`summarize`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Display,
    EnumString,
    IntoStaticStr,
    VariantNames,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum GroupBy {
    /// [`Queue::tape_pool_name`]
    TapePoolName,
    /// [`Queue::logical_library_name`]
    LogicalLibraryName,
    /// [`Queue::virtual_organization_name`]
    VirtualOrganizationName,
}

impl GroupBy {
    /// The value of the grouping field of `request`.
    fn value(self, request: &Queue) -> &str {
        match self {
            Self::TapePoolName => &request.tape_pool_name,
            Self::LogicalLibraryName => &request.logical_library_name,
            Self::VirtualOrganizationName => &request.virtual_organization_name,
        }
    }
}

/// The field the summaries are sorted by in a [`summarize`].
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Display,
    EnumString,
    IntoStaticStr,
    VariantNames,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum OrderBy {
    /// [`QueueSummary::min_age`]
    MinAge,
    /// [`QueueSummary::oldest_age`]
    OldestAge,
    /// [`QueueSummary::queued_file_count`]
    QueuedFileCount,
    /// [`QueueSummary::queued_byte_count`] (the default)
    #[default]
    QueuedByteCount,
    /// [`QueueSummary::mount_count`]
    MountCount,
    /// [`QueueSummary::transferred_file_count`]
    TransferredFileCount,
    /// [`QueueSummary::transferred_byte_count`]
    TransferredByteCount,
    /// [`QueueSummary::tapes_count`]
    TapesCount,
    /// [`QueueSummary::tapes_file_count`]
    TapesFileCount,
    /// [`QueueSummary::tapes_byte_count`]
    TapesByteCount,
    /// [`QueueSummary::tapes_capacity`]
    TapesCapacity,
    /// [`QueueSummary::highest_priority`]
    HighestPriority,
}

impl OrderBy {
    /// The sort key of `summary`.
    fn value(self, summary: &QueueSummary) -> u64 {
        match self {
            Self::MinAge => summary.min_age.as_secs(),
            Self::OldestAge => summary.oldest_age.as_secs(),
            Self::QueuedFileCount => summary.queued_file_count,
            Self::QueuedByteCount => summary.queued_byte_count,
            Self::MountCount => summary.mount_count,
            Self::TransferredFileCount => summary.transferred_file_count,
            Self::TransferredByteCount => summary.transferred_byte_count,
            Self::TapesCount => summary.tapes_count.unwrap_or_default() as u64,
            Self::TapesFileCount => summary.tapes_file_count,
            Self::TapesByteCount => summary.tapes_byte_count,
            Self::TapesCapacity => summary.tapes_capacity,
            Self::HighestPriority => summary.highest_priority,
        }
    }
}

/// The queues sharing a value of a field, summed up (see [`summarize`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Keyed, PyModel)]
#[key(group_by, group_value)]
pub struct QueueSummary {
    /// The field the queues are grouped by
    pub group_by: GroupBy,
    /// Its value in this group
    pub group_value: String,
    /// Lowest minimum request age
    #[model(default)]
    pub min_age: Duration,
    /// Age of the oldest request
    #[model(default)]
    pub oldest_age: Duration,
    /// Files queued
    #[model(default)]
    pub queued_file_count: u64,
    /// Bytes queued
    #[model(default, unit = Byte)]
    pub queued_byte_count: u64,
    /// Drives currently mounted
    #[model(default)]
    pub mount_count: u64,
    /// Files transferred by the current mounts
    #[model(default)]
    pub transferred_file_count: u64,
    /// Bytes transferred by the current mounts
    #[model(default, unit = Byte)]
    pub transferred_byte_count: u64,
    /// Distinct tapes the requests are for (retrieves only)
    #[model(default)]
    pub tapes_count: Option<usize>,
    /// Files on the tapes of the pools
    #[model(default)]
    pub tapes_file_count: u64,
    /// Bytes on the tapes of the pools
    #[model(default, unit = Byte)]
    pub tapes_byte_count: u64,
    /// Capacity of the tapes of the pools
    #[model(default, unit = Byte)]
    pub tapes_capacity: u64,
    /// Highest priority
    #[model(default)]
    pub highest_priority: u64,
}

/// The queues given to [`summarize`] are not all of the same [`RequestType`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the queues to summarize must all be archive queues, or all retrieve queues")]
pub struct MixedRequestTypesError;

/// Sums up the queues sharing a value of `group_by`, sorted by `order_by` (ascending).
///
/// The queues must all have the same [`RequestType`]; the distinct tapes are counted for retrieve queues only.
///
/// # Errors
///
/// [`MixedRequestTypesError`] when archive and retrieve queues are mixed.
pub fn summarize(
    requests: &[Queue],
    group_by: GroupBy,
    order_by: OrderBy,
) -> Result<Vec<QueueSummary>, MixedRequestTypesError> {
    let Some(first) = requests.first() else {
        return Ok(Vec::new());
    };
    if requests
        .iter()
        .any(|r| r.request_type != first.request_type)
    {
        return Err(MixedRequestTypesError);
    }
    let mut groups: BTreeMap<&str, Vec<&Queue>> = BTreeMap::new();
    for request in requests {
        groups
            .entry(group_by.value(request))
            .or_default()
            .push(request);
    }
    let mut summaries: Vec<_> = groups
        .into_iter()
        .map(|(value, members)| {
            let tapes: HashSet<_> = members.iter().map(|r| r.vid.as_deref()).collect();
            QueueSummary {
                group_by,
                group_value: value.to_owned(),
                min_age: members.iter().map(|r| r.min_age).min().unwrap_or_default(),
                oldest_age: members
                    .iter()
                    .map(|r| r.oldest_age)
                    .max()
                    .unwrap_or_default(),
                queued_file_count: members.iter().map(|r| r.queued_file_count).sum(),
                queued_byte_count: members.iter().map(|r| r.queued_byte_count).sum(),
                mount_count: members.iter().map(|r| r.mount_count).sum(),
                transferred_file_count: members.iter().map(|r| r.transferred_file_count).sum(),
                transferred_byte_count: members.iter().map(|r| r.transferred_byte_count).sum(),
                tapes_count: (first.request_type == RequestType::Retrieve).then_some(tapes.len()),
                tapes_file_count: members.iter().map(|r| r.tapes_file_count).sum(),
                tapes_byte_count: members.iter().map(|r| r.tapes_byte_count).sum(),
                tapes_capacity: members.iter().map(|r| r.tapes_capacity).sum(),
                highest_priority: members.iter().map(|r| r.priority).max().unwrap_or_default(),
            }
        })
        .collect();
    summaries.sort_by_key(|summary| order_by.value(summary));
    Ok(summaries)
}

/// Sum up the queues sharing a value of `group_by`, sorted by `order_by` (ascending).
///
/// The queues must all have the same request type; the distinct tapes are counted for retrieve queues only.
///
/// # Errors
///
/// Mixing archive and retrieve queues raises a `ValueError`.
#[cfg(feature = "python")]
#[pyo3::pyfunction]
#[pyo3(name = "summarize", signature = (queues, group_by, order_by="queued_byte_count"))]
pub fn py_summarize(
    queues: &pyo3::Bound<'_, pyo3::PyAny>,
    group_by: &str,
    order_by: &str,
) -> pyo3::PyResult<Vec<pyo3::Py<PyQueueSummary>>> {
    let summaries = summarize(
        &Vec::<Queue>::load(queues)?,
        parse_literal(group_by)?,
        parse_literal(order_by)?,
    )
    .map_err(|error| pyo3::exceptions::PyValueError::new_err(error.to_string()))?;
    summaries
        .into_iter()
        .map(|summary| summary.store(queues.py()))
        .collect()
}
