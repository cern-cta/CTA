/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/PriorityMaps.hpp"

#include "common/exception/Exception.hpp"
#include "common/log/Constants.hpp"

namespace cta::log {

const std::map<int, std::string> PriorityMaps::c_priorityToTextMap = {
  {CRITICAL, "CRITICAL"},
  {ERROR,    "ERROR"   },
  {WARNING,  "WARNING" },
  {INFO,     "INFO"    },
  {DEBUG,    "DEBUG"   },
};

const std::map<std::string, int> PriorityMaps::c_configTextToPriorityMap = [] {
  std::map<std::string, int> levels;
  for (const auto& [priority, name] : c_priorityToTextMap) {
    levels.emplace(name, priority);
  }
  return levels;
}();

std::string PriorityMaps::getPriorityText(const int priority) {
  std::string ret = "";
  try {
    ret = c_priorityToTextMap.at(priority);
  } catch (const std::exception&) {
    //if no corresponding priority, we return an empty string
  }
  return ret;
}

}  // namespace cta::log
