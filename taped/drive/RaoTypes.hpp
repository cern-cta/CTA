/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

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
