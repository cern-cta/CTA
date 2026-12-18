/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "runtime/Application.hpp"

#include <nlohmann/json.hpp>

namespace cta::runtime {

std::string serviceVersionJson(const std::string& appName) {
  const nlohmann::ordered_json metadata = {
    {"service", appName                 },
    {"version", std::string(CTA_VERSION)}
  };
  return metadata.dump();
}

}  // namespace cta::runtime
