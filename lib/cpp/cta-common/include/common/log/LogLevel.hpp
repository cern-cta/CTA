/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <string_view>

namespace cta::log {

/// Ordered from most to least severe for threshold filtering.
enum class Level { CRITICAL, ERROR, WARNING, INFO, DEBUG };

using enum Level;

bool isValidLogLevel(std::string_view name) noexcept;

/// Parse a CTA log level or throw cta::exception::Exception for an unknown name.
Level toLogLevel(std::string_view name);

/// Return the CTA log level name, or an empty view for an unknown priority.
std::string_view logLevelName(Level priority) noexcept;

}  // namespace cta::log
