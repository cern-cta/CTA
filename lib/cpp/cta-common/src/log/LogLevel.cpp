/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/LogLevel.hpp"

#include "common/exception/Exception.hpp"
#include "common/log/PriorityMaps.hpp"

namespace cta::log {

//------------------------------------------------------------------------------
// toLogLevel
//------------------------------------------------------------------------------
int toLogLevel(std::string_view s) {
  const auto& levels = PriorityMaps::c_configTextToPriorityMap;
  const auto it = levels.find(std::string(s));
  if (it == levels.end()) {
    throw exception::Exception(std::string(s) + " is not a valid log level");
  }
  return it->second;
}

}  // namespace cta::log
