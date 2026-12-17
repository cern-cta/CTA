/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/PriorityMaps.hpp"

#include "common/exception/Exception.hpp"
#include "common/log/Constants.hpp"

namespace cta::log {

const std::map<int, std::string> PriorityMaps::c_priorityToTextMap = {
  {CRIT,    "CRIT" },
  {ERR,     "ERROR"},
  {WARNING, "WARN" },
  {INFO,    "INFO" },
  {DEBUG,   "DEBUG"},
};

const std::map<std::string, int> PriorityMaps::c_configTextToPriorityMap = {
  {"CRIT",    CRIT   },
  {"ERR",     ERR    },
  {"WARNING", WARNING},
  {"INFO",    INFO   },
  {"DEBUG",   DEBUG  },
};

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
