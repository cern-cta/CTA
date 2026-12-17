/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/LogLevel.hpp"

#include "common/exception/Exception.hpp"

#include <algorithm>
#include <string>

namespace cta::log {
namespace {

struct LogLevel {
  Level priority;
  std::string_view name;
};

constexpr LogLevel levels[] = {
  {CRITICAL, "CRITICAL"},
  {ERROR,    "ERROR"   },
  {WARNING,  "WARNING" },
  {INFO,     "INFO"    },
  {DEBUG,    "DEBUG"   },
};

auto findByName(std::string_view name) noexcept {
  return std::ranges::find(levels, name, &LogLevel::name);
}

}  // namespace

bool isValidLogLevel(std::string_view name) noexcept {
  return findByName(name) != std::end(levels);
}

Level toLogLevel(std::string_view name) {
  const auto it = findByName(name);
  if (it == std::end(levels)) {
    throw exception::Exception(std::string(name) + " is not a valid log level");
  }
  return it->priority;
}

std::string_view logLevelName(Level priority) noexcept {
  const auto it = std::ranges::find(levels, priority, &LogLevel::priority);
  return it == std::end(levels) ? std::string_view {} : it->name;
}

}  // namespace cta::log
