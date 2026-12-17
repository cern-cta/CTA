/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/log/Constants.hpp"

#include <string_view>

namespace cta::log {

bool isValidLogLevel(std::string_view name) noexcept;

/// Return the priority for a CTA log level or throw cta::exception::Exception for an unknown name.
int toLogLevel(std::string_view name);

/// Return the CTA log level name, or an empty view for an unknown priority.
std::string_view logLevelName(int priority) noexcept;

}  // namespace cta::log
