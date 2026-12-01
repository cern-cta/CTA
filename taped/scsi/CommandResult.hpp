/*
 * SPDX-FileCopyrightText: 2021-2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "Structures.hpp"

#include <cstdint>
#include <optional>
#include <string>

namespace cta::tape::SCSI {

/// Validated current sense information; command-specific callers decide whether to retry or accept it.
struct SenseInfo {
  uint8_t key;
  uint8_t asc;
  uint8_t ascq;
  std::string message;

  /// Combine ASC and ASCQ for comparison with senseConstants.
  uint16_t ascAscq() const { return (static_cast<uint16_t>(asc) << 8) | ascq; }
};

/// @brief Decode a completed SCSI command without applying command-specific error policy.
///
/// sense must be the buffer attached to sgio with setSenseBuffer().
/// @return nullopt for GOOD, or validated current sense for CHECK CONDITION, which the caller must handle.
/// @throws cta::exception::Exception On a buffer mismatch, transport failure, malformed or deferred sense,
/// or any other command status.
[[nodiscard]] std::optional<SenseInfo> decodeCommandResult(const Structures::LinuxSGIO_t& sgio,
                                                           Structures::senseData_t<255>& sense,
                                                           const std::string& context);

}  // namespace cta::tape::SCSI
