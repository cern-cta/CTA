/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "runtime/config/ValidationResult.hpp"

#include <cstddef>
#include <cstdint>
#include <set>
#include <string>
#include <vector>

namespace cta::common::simulation {

/// Media properties and inventory shared by virtual drives and catalogue setup.
struct VirtualMediaTypeConfig {
  std::string name {};
  std::string vid_prefix {};
  uint64_t capacity_bytes = 0;
  uint32_t max_write_rate_hz = 0;
  uint32_t max_read_rate_hz = 0;
  bool persist_on_flush = false;
  uint32_t count = 0;

  static constexpr std::size_t memberCount() { return 7; }

  runtime::ValidationResult validate() const {
    runtime::ValidationResult result;
    if (name.empty()) {
      result.addError("name", "cannot be empty");
    }
    if (vid_prefix.empty()) {
      result.addError("vid_prefix", "cannot be empty");
    }
    if (capacity_bytes == 0) {
      result.addError("capacity_bytes", "must be positive");
    }
    if (count == 0) {
      result.addError("count", "must be positive");
    }
    return result;
  }
};

/// Library-wide robot settings and the media inventory from library.toml.
struct VirtualLibraryConfig {
  std::string name {};
  // Robot transport time during mounting, excluding time spent waiting for the robot.
  // Equal bounds give a fixed duration; both zero disable the delay.
  uint32_t mount_duration_min_ms = 0;
  uint32_t mount_duration_max_ms = 0;
  uint32_t changer_timeout_ms = 30'000;
  std::vector<VirtualMediaTypeConfig> media_types {};

  static constexpr std::size_t memberCount() { return 5; }

  runtime::ValidationResult validate() const {
    runtime::ValidationResult result;
    if (name.empty()) {
      result.addError("name", "cannot be empty");
    }
    if (mount_duration_max_ms < mount_duration_min_ms) {
      result.addError("mount_duration_max_ms", "must be greater than or equal to mount_duration_min_ms");
    }
    if (media_types.empty()) {
      result.addError("media_types", "must contain at least one media type");
    }
    std::set<std::string> prefixes;
    for (std::size_t i = 0; i < media_types.size(); ++i) {
      const auto field = "media_types[" + std::to_string(i) + "]";
      const auto& mediaType = media_types[i];
      result.merge(field, mediaType.validate());
      if (!prefixes.insert(mediaType.vid_prefix).second) {
        result.addError(field + ".vid_prefix", "duplicate prefix '" + mediaType.vid_prefix + "'");
      }
    }
    return result;
  }
};

/// Root wrapper matching the [library] table; validation is propagated to all nested entries.
struct VirtualLibraryFileConfig {
  VirtualLibraryConfig library {};

  static constexpr std::size_t memberCount() { return 1; }

  runtime::ValidationResult validate() const {
    runtime::ValidationResult result;
    result.merge("library", library.validate());
    return result;
  }
};

}  // namespace cta::common::simulation
