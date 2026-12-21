/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/exception/Exception.hpp"

namespace cta::exception {

/// The drive could not establish that a cartridge is ready for I/O.
CTA_GENERATE_EXCEPTION_CLASS(MediaNotReady);

}  // namespace cta::exception
