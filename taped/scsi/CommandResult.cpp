/*
 * SPDX-FileCopyrightText: 2021-2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "CommandResult.hpp"

#include "Exception.hpp"

namespace cta::tape::SCSI {

std::optional<SenseInfo> decodeCommandResult(const Structures::LinuxSGIO_t& sgio,
                                             Structures::senseData_t<255>& sense,
                                             const std::string& context) {
  if (sgio.sbp != reinterpret_cast<unsigned char*>(&sense)) {
    throw cta::exception::Exception(context + ": supplied sense buffer does not match the SG_IO sense buffer");
  }
  // Transport failures take precedence over any sense returned with them.
  checkAndThrowSgHostStatus(sgio, context);
  if (sgio.driver_status != DriverStatus::OK && sgio.driver_status != DriverStatus::SENSE) {
    checkAndThrowSgDriverStatus(sgio, context);
  }
  if (sgio.status == Status::CHECK_CONDITION) {
    const bool fixed = sense.isFixedFormat();
    const bool descriptor = sense.isDescriptorFormat();
    if ((!fixed && !descriptor) || sgio.sb_len_wr > sgio.mx_sb_len || sgio.sb_len_wr < 8
        || (fixed && (sgio.sb_len_wr < 14 || sense.fixedFormat.additionalSenseLength < 6))) {
      throw cta::exception::Exception(context + ": malformed or truncated SCSI sense data");
    }
    // Deferred errors concern an earlier command and cannot establish this command's outcome.
    if (sense.isCurrent()) {
      return SenseInfo {sense.getSenseKey(),
                        sense.getASC(),
                        sense.getASCQ(),
                        Exception(sgio.status, &sense, context).getMessageValue()};
    }
  }
  ExceptionLauncher(sgio, context);
  return std::nullopt;
}

}  // namespace cta::tape::SCSI
