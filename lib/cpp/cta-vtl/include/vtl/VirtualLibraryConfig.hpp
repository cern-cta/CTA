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

namespace cta::vtl {

/// Simulation settings shared by all cartridges of a media type.
struct VirtualMediaSimulationConfig {
  uint32_t max_write_rate_hz = 0;
  uint32_t max_read_rate_hz = 0;
  bool persist_on_flush = true;
  // Failure test only: the probability that a file spends its one injected fault on this media
  // type. Zero disables the injection. See VirtualDrive::maybeInjectFault() for the guarantee
  // that one file loses at most one retry attempt.
  double transfer_failure_rate = 0.0;
  double retrieve_failure_rate = 0.0;

  static constexpr std::size_t memberCount() { return 5; }
};

/// Catalogue properties and simulation settings from media-types.toml.
struct VirtualMediaTypeConfig {
  std::string name {};
  std::string cartridge {};
  uint64_t capacity_bytes = 0;
  VirtualMediaSimulationConfig simulation {};

  static constexpr std::size_t memberCount() { return 4; }

  runtime::ValidationResult validate() const {
    runtime::ValidationResult result;
    if (name.empty()) {
      result.addError("name", "cannot be empty");
    }
    if (cartridge.empty()) {
      result.addError("cartridge", "cannot be empty");
    }
    if (capacity_bytes == 0) {
      result.addError("capacity_bytes", "must be positive");
    }
    if (simulation.transfer_failure_rate < 0.0 || simulation.transfer_failure_rate > 1.0) {
      result.addError("simulation.transfer_failure_rate", "must be between 0.0 and 1.0");
    }
    if (simulation.retrieve_failure_rate < 0.0 || simulation.retrieve_failure_rate > 1.0) {
      result.addError("simulation.retrieve_failure_rate", "must be between 0.0 and 1.0");
    }
    return result;
  }
};

/// Named media types are unique so cartridge references resolve unambiguously.
struct VirtualMediaTypesConfig {
  std::vector<VirtualMediaTypeConfig> media_types {};

  static constexpr std::size_t memberCount() { return 1; }

  runtime::ValidationResult validate() const {
    runtime::ValidationResult result;
    if (media_types.empty()) {
      result.addError("media_types", "must contain at least one media type");
    }
    std::set<std::string> names;
    for (std::size_t i = 0; i < media_types.size(); ++i) {
      const auto field = "media_types[" + std::to_string(i) + "]";
      const auto& mediaType = media_types[i];
      result.merge(field, mediaType.validate());
      if (!names.insert(mediaType.name).second) {
        result.addError(field + ".name", "duplicate name '" + mediaType.name + "'");
      }
    }
    return result;
  }
};

/// Stationary cartridge metadata, addressed by VID independently of its physical location.
struct VirtualTapeConfig {
  std::string media_type {};

  static constexpr std::size_t memberCount() { return 1; }

  runtime::ValidationResult validate() const {
    runtime::ValidationResult result;
    if (media_type.empty()) {
      result.addError("media_type", "cannot be empty");
    }
    return result;
  }
};

/// Library-wide robot settings from library.toml.
struct VirtualLibraryConfig {
  // Robot transport time during mounting, excluding time spent waiting for the robot.
  // Equal bounds give a fixed duration; both zero disable the delay.
  uint32_t mount_duration_min_ms = 0;
  uint32_t mount_duration_max_ms = 0;

  static constexpr std::size_t memberCount() { return 2; }

  runtime::ValidationResult validate() const {
    runtime::ValidationResult result;
    if (mount_duration_max_ms < mount_duration_min_ms) {
      result.addError("mount_duration_max_ms", "must be greater than or equal to mount_duration_min_ms");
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

}  // namespace cta::vtl
