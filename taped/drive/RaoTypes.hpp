/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

// These types describe the hardware RAO capabilities and requests exposed by DriveInterface.
// They belong to the drive interface because they are independent of the RAO algorithms in taped/rao/.
// Keeping them here lets us package the drive code without including those algorithms.
namespace cta::tape::drive {

/// Drive limits for recommended access ordering.
struct RaoLimits {
  uint16_t maxSupported = 0;
  uint16_t maxSize = 0;
};

/// File identifier and block range for a recommended access order request.
struct RaoBlockRange {
  unsigned char fseq[10] = {};
  uint64_t begin = 0;
  uint64_t end = 0;
};

}  // namespace cta::tape::drive
