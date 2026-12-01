/*
 * SPDX-FileCopyrightText: 2021-2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "CommandResult.hpp"

#include "Exception.hpp"

namespace cta::tape::SCSI {

namespace {

// Fixed-format and descriptor-format sense data store the additional-length field at byte 7.
// The field counts the bytes that follow it.
constexpr unsigned senseHeaderSize = 8;

// Fixed-format ASC and ASCQ occupy bytes 12 and 13.
constexpr unsigned fixedSenseRequiredSize = 14;

}  // namespace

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
    if (!fixed && !sense.isDescriptorFormat()) {
      throw cta::exception::Exception(context + ": unrecognized SCSI sense data format");
    }

    if (sgio.sb_len_wr > sgio.mx_sb_len) {
      throw cta::exception::Exception(context + ": reported SCSI sense length exceeds the supplied buffer");
    }
    if (sgio.sb_len_wr < senseHeaderSize) {
      throw cta::exception::Exception(context + ": SCSI sense data is too short to contain the header");
    }

    if (fixed) {
      if (sgio.sb_len_wr < fixedSenseRequiredSize) {
        throw cta::exception::Exception(context + ": fixed-format SCSI sense data is too short to contain ASC/ASCQ");
      }
      if (sense.fixedFormat.additionalSenseLength < fixedSenseRequiredSize - senseHeaderSize) {
        throw cta::exception::Exception(context + ": fixed-format additional sense length does not include ASC/ASCQ");
      }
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
