/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/exception/Exception.hpp"
#include "common/log/Constants.hpp"

namespace cta::log {

//------------------------------------------------------------------------------
// toLogLevel
//------------------------------------------------------------------------------
int toLogLevel(std::string_view s) {
  if (s == "CRIT") {
    return CRIT;
  }
  if (s == "ERR") {
    return ERR;
  }
  if (s == "WARNING") {
    return WARNING;
  }
  if (s == "INFO") {
    return INFO;
  }
  if (s == "DEBUG") {
    return DEBUG;
  }

  throw exception::Exception(std::string(s) + " is not a valid log level");
}

}  // namespace cta::log
