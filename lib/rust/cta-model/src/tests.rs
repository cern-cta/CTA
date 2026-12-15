// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The helpers of the conversion tests, and the tests of the common types.
//!
//! The conversion tests of each group (`<group>/tests.rs`) replay the `cta-admin --jsonl` samples of the `cta-sdk` unit
//! tests (`lib/python/cta-sdk/tests/unit/cta/sdk/daos/cta_admin/data/`): each sample is parsed into its protobuf
//! record, converted, and compared with the model the Python DAO tests expect.

use jiff::Timestamp;
use serde::de::DeserializeOwned;

use super::*;
use crate::{
    ConversionError,
    convert::{optional_timestamp, timestamp},
    library::MountType,
    scheduler::RequestType,
    test_support::parse,
};

/// The `Timestamp` of a Unix time in seconds
pub(super) fn ts(secs: i64) -> Timestamp {
    Timestamp::from_second(secs).unwrap()
}

pub(super) fn log(username: &str, host: &str, time: i64) -> EntryLog {
    EntryLog {
        user_name: username.into(),
        host_name: host.into(),
        time: ts(time),
    }
}

pub(super) fn metadata(creation: EntryLog, update: EntryLog, comment: &str) -> Metadata {
    Metadata {
        creation,
        update,
        comment: comment.into(),
    }
}

/// The records of a `cta-admin --jsonl` sample, converted
pub(super) fn convert<R, T>(jsonl: &str) -> Vec<T>
where
    R: DeserializeOwned,
    T: TryFrom<R, Error = ConversionError>,
{
    parse::<R>(jsonl)
        .into_iter()
        .map(|record| T::try_from(record).expect("the record converts"))
        .collect()
}

#[test]
fn mount_type_conversions() {
    use cta_protobuf::cta::admin::MountType as Proto;

    assert_eq!(
        MountType::convert("f", Proto::ArchiveForUser).unwrap(),
        Some(MountType::Archive)
    );
    assert_eq!(
        MountType::convert("f", Proto::ArchiveForRepack).unwrap(),
        Some(MountType::Archive)
    );
    assert_eq!(
        MountType::convert("f", Proto::Retrieve).unwrap(),
        Some(MountType::Retrieve)
    );
    assert_eq!(
        MountType::convert("f", Proto::Label).unwrap(),
        Some(MountType::Label)
    );
    assert_eq!(MountType::convert("f", Proto::NoMount).unwrap(), None);
    assert!(MountType::convert("f", Proto::UnknownMountType).is_err());
    assert_eq!(MountType::Archive.to_string(), "ARCHIVE");
}

#[test]
fn request_type_conversions() {
    use cta_protobuf::cta::admin::{MountType as ProtoMount, RequestType as ProtoRequest};

    assert_eq!(
        RequestType::convert("f", ProtoRequest::ArchiveRequest).unwrap(),
        RequestType::Archive
    );
    assert_eq!(
        RequestType::convert("f", ProtoRequest::RetrieveRequest).unwrap(),
        RequestType::Retrieve
    );
    assert!(RequestType::convert("f", ProtoRequest::Total).is_err());

    assert_eq!(
        RequestType::from_mount_type("f", ProtoMount::ArchiveForRepack).unwrap(),
        RequestType::Archive
    );
    assert_eq!(
        RequestType::from_mount_type("f", ProtoMount::Retrieve).unwrap(),
        RequestType::Retrieve
    );
    for invalid in [
        ProtoMount::NoMount,
        ProtoMount::Label,
        ProtoMount::UnknownMountType,
    ] {
        assert!(RequestType::from_mount_type("f", invalid).is_err());
    }
    assert_eq!(RequestType::Retrieve.to_string(), "RETRIEVE");
}

#[test]
fn timestamps() {
    assert_eq!(timestamp("f", 0).unwrap(), ts(0));
    assert!(matches!(
        timestamp("f", u64::MAX).unwrap_err(),
        ConversionError::InvalidTimestamp {
            field: "f",
            value: u64::MAX
        }
    ));
    assert_eq!(optional_timestamp("f", 0).unwrap(), None);
    assert_eq!(optional_timestamp("f", 60).unwrap(), Some(ts(60)));
}

/// Every string enum serializes to the same text as its `Display`.
#[test]
fn enums_serialize_as_they_display() {
    fn check<T: serde::Serialize + std::fmt::Display>(values: &[T]) {
        for value in values {
            assert_eq!(
                serde_json::to_value(value).unwrap(),
                value.to_string(),
                "{value}"
            );
        }
    }
    use crate::{
        file::ChecksumAlgorithm,
        library::{DriveOperatingState, LibraryState, TapeSessionState},
        routing::ArchiveRouteType,
        scheduler::{GroupBy, OrderBy, RepackOperation, RepackState},
        tape::{LabelFormat, TapeState},
    };
    check(&[TapeState::RepackingDisabled, TapeState::Active]);
    check(&[RepackState::ToExpand, RepackState::Pending]);
    check(&[RepackOperation::AddCopies]);
    check(&[ChecksumAlgorithm::XxHash64, ChecksumAlgorithm::Crc32c]);
    check(&[LabelFormat::Cta, LabelFormat::EnstoreLarge]);
    check(&[DriveOperatingState::Up]);
    check(&[TapeSessionState::DrainingToDisk]);
    check(&[LibraryState::Disabled]);
    check(&[ArchiveRouteType::Repack]);
    check(&[MountType::Label]);
    check(&[RequestType::Retrieve]);
    check(&[GroupBy::TapePoolName]);
    check(&[OrderBy::MinAge]);
    assert_eq!(RepackState::ToExpand.to_string(), "TO_EXPAND");
    assert_eq!(LabelFormat::EnstoreLarge.to_string(), "ENSTORE_LARGE");
    assert_eq!(ChecksumAlgorithm::XxHash64.to_string(), "XXHASH64");
}
