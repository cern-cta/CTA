// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! Checksums of the archived files

use std::{fmt, num::ParseIntError, ops::Deref, str::FromStr};

use cta_protobuf::cta::common::checksum_blob::checksum::Type as ProtoChecksumType;
use serde::{Serialize, Serializer};
use strum::{Display, EnumString, IntoStaticStr};

use crate::PyModel;

/// An error type for the conversion of checksum types. Useful to convert between EOS and CTA.
#[derive(Debug, thiserror::Error)]
pub enum ChecksumAlgorithmError {
    /// Error parsing a checksum name string
    #[error("Error parsing string '{0}'")]
    Parse(String),
    /// Error converting from a source checksum type, named as in its source (e.g. `NONE` for the protocol)
    #[error("Source checksum value not supported: {0}")]
    UnknownType(String),
}

/// An error returned by [`hex_to_byte_array`] when the input string cannot be decoded.
#[derive(Debug, thiserror::Error)]
pub enum HexDecodeError {
    /// A non-hexadecimal character was found in the input string.
    #[error("non-hexadecimal character: '{0}'")]
    NonHexCharacter(char),
    /// An integer parsing error from `std`.
    #[error("hexadecimal parsing error: {0}")]
    ParseInt(#[from] ParseIntError),
}

/// Decodes a hexadecimal string into its bytes, most significant byte first.
///
/// An optional `0x`/`0X` prefix is accepted and an odd number of digits is
/// treated as if it were left-padded with a zero, so `"0x1a2"` decodes to
/// `[0x01, 0xa2]`. An empty string (or a bare prefix) decodes to an empty
/// vector.
///
/// # Errors
///
/// Returns a [`HexDecodeError`] if the input contains anything other than
/// hexadecimal digits, including non-ASCII characters.
pub fn hex_to_byte_array(hex_string: &str) -> Result<Vec<u8>, HexDecodeError> {
    let digits = hex_string
        .strip_prefix("0x")
        .or_else(|| hex_string.strip_prefix("0X"))
        .unwrap_or(hex_string);

    // Reject anything that is not an ASCII hex digit up front
    if let Some(invalid) = digits.chars().find(|c| !c.is_ascii_hexdigit()) {
        return Err(HexDecodeError::NonHexCharacter(invalid));
    }

    // From here on every character is one ASCII byte, so byte offsets and
    // character offsets coincide.
    let mut bytes = Vec::with_capacity(digits.len().div_ceil(2));
    let mut offset = 0;

    // An odd number of digits means the leading nibble stands alone.
    if digits.len() % 2 == 1 {
        bytes.push(u8::from_str_radix(&digits[..1], 16)?);
        offset = 1;
    }

    while offset < digits.len() {
        bytes.push(u8::from_str_radix(&digits[offset..offset + 2], 16)?);
        offset += 2;
    }

    Ok(bytes)
}

impl TryFrom<ProtoChecksumType> for ChecksumAlgorithm {
    type Error = ChecksumAlgorithmError;

    fn try_from(value: ProtoChecksumType) -> Result<Self, Self::Error> {
        Ok(match value {
            ProtoChecksumType::None => {
                return Err(ChecksumAlgorithmError::UnknownType(
                    ProtoChecksumType::None.as_str_name().to_owned(),
                ));
            }
            ProtoChecksumType::Adler32 => Self::Adler32,
            ProtoChecksumType::Crc32 => Self::Crc32,
            ProtoChecksumType::Crc32c => Self::Crc32c,
            ProtoChecksumType::Md5 => Self::Md5,
            ProtoChecksumType::Sha1 => Self::Sha1,
            ProtoChecksumType::Crc64 => Self::Crc64,
            ProtoChecksumType::Sha256 => Self::Sha256,
            ProtoChecksumType::Xxhash64 => Self::XxHash64,
            ProtoChecksumType::Blake3 => Self::Blake3,
            ProtoChecksumType::Hwh64 => Self::HwH64,
        })
    }
}

impl From<ChecksumAlgorithm> for ProtoChecksumType {
    fn from(value: ChecksumAlgorithm) -> Self {
        match value {
            ChecksumAlgorithm::Adler32 => Self::Adler32,
            ChecksumAlgorithm::Crc32 => Self::Crc32,
            ChecksumAlgorithm::Crc32c => Self::Crc32c,
            ChecksumAlgorithm::Md5 => Self::Md5,
            ChecksumAlgorithm::Sha1 => Self::Sha1,
            ChecksumAlgorithm::Crc64 => Self::Crc64,
            ChecksumAlgorithm::Sha256 => Self::Sha256,
            ChecksumAlgorithm::XxHash64 => Self::Xxhash64,
            ChecksumAlgorithm::Blake3 => Self::Blake3,
            ChecksumAlgorithm::HwH64 => Self::Hwh64,
        }
    }
}

/// Types of checksums.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Display, EnumString, IntoStaticStr, Serialize, PyModel,
)]
#[strum(serialize_all = "UPPERCASE")]
#[serde(rename_all = "UPPERCASE")]
#[non_exhaustive]
pub enum ChecksumAlgorithm {
    /// `ADLER 32`
    Adler32,
    /// `CRC-32`
    Crc32,
    /// `CRC32C`
    Crc32c,
    /// `MD5`
    Md5,
    /// `SHA-1`
    Sha1,
    /// `CRC-64`
    Crc64,
    /// `SHA-256`
    Sha256,
    /// `xxHash64`
    XxHash64,
    /// `BLAKE3`
    Blake3,
    /// `HighwayHash64`
    HwH64,
}

impl ChecksumAlgorithm {
    /// Convert a string to a [`ChecksumAlgorithm`], according to EOS convention
    ///
    /// # Errors
    /// Unknown hash function names will result in a [`ChecksumAlgorithmError`]
    pub fn try_from_eos(text: impl AsRef<str>) -> Result<Self, ChecksumAlgorithmError> {
        Ok(match text.as_ref() {
            "adler" | "adler32" => Self::Adler32,
            "blake3" => Self::Blake3,
            "crc32" => Self::Crc32,
            "crc32c" => Self::Crc32c,
            "md5" => Self::Md5,
            "sha" => Self::Sha1,
            "sha256" => Self::Sha256,
            "crc64" => Self::Crc64,
            "xxhash64" => Self::XxHash64,
            "hwh64" => Self::HwH64,
            s => return Err(ChecksumAlgorithmError::Parse(s.into())),
        })
    }
}

/// Bytes written as a hexadecimal string: in lowercase, without a prefix and with two digits per byte.
///
/// This is how they are displayed, serialized, and seen from Python.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HexBytes(Vec<u8>);

impl From<Vec<u8>> for HexBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl From<HexBytes> for Vec<u8> {
    fn from(value: HexBytes) -> Self {
        value.0
    }
}

impl Deref for HexBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

/// Decodes a hexadecimal string (see [`hex_to_byte_array`]).
impl FromStr for HexBytes {
    type Err = HexDecodeError;

    fn from_str(text: &str) -> Result<Self, HexDecodeError> {
        hex_to_byte_array(text).map(Self)
    }
}

impl fmt::Display for HexBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl Serialize for HexBytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// An enum-based, unambiguous, representation of a checksum.
///
/// The value is held most significant byte first: the order
/// in which `cta-admin` prints it and EOS stores it
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, PyModel)]
#[model(frozen)]
pub struct Checksum {
    /// The type of the checksum
    pub r#type: ChecksumAlgorithm,
    /// The content, most significant byte first
    pub value: HexBytes,
}

impl Checksum {
    /// Create a checksum from its components
    pub fn new(r#type: ChecksumAlgorithm, value: impl Into<HexBytes>) -> Self {
        Self {
            r#type,
            value: value.into(),
        }
    }

    /// The value as a lowercase hexadecimal string.
    #[must_use]
    pub fn hex_value(&self) -> String {
        self.value.to_string()
    }

    /// The value in the byte order of a CTA checksum blob, least significant byte first.
    #[must_use]
    pub fn blob_value(&self) -> Vec<u8> {
        self.value.iter().rev().copied().collect()
    }
}

/// The checksums of the `tapefile ls` and `recycletf ls` records carry their value as a hexadecimal string.
impl TryFrom<&cta_protobuf::cta::admin::Checksum> for Checksum {
    type Error = ChecksumAlgorithmError;

    fn try_from(src: &cta_protobuf::cta::admin::Checksum) -> Result<Self, Self::Error> {
        Ok(Self {
            r#type: src.r#type().try_into()?,
            value: src
                .value
                .parse()
                .map_err(|e: HexDecodeError| ChecksumAlgorithmError::Parse(e.to_string()))?,
        })
    }
}

/// The checksums of the checksum blobs (`cta.common.ChecksumBlob`) carry their value as bytes, least significant first.
impl TryFrom<&cta_protobuf::cta::common::checksum_blob::Checksum> for Checksum {
    type Error = ChecksumAlgorithmError;

    fn try_from(
        src: &cta_protobuf::cta::common::checksum_blob::Checksum,
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            r#type: src.r#type().try_into()?,
            value: src.value.iter().rev().copied().collect::<Vec<_>>().into(),
        })
    }
}
