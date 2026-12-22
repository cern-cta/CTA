/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "vtl/InMemoryTape.hpp"

#include <filesystem>
#include <utility>

namespace cta::vtl {

/// @brief Persists an InMemoryTape in a single .tape file.
/// Assumes exclusive write access for the duration of the cartridge session.
class TapePersistence {
public:
  explicit TapePersistence(std::filesystem::path path) : m_path(std::move(path)) {}

  const std::filesystem::path& path() const { return m_path; }

  /// @brief Load the cartridge and establish the baseline for incremental saves.
  /// Ignore an incomplete trailing batch.
  InMemoryTape load(uint64_t capacity);

  /// Save pending changes and mark the tape clean on success.
  void save(InMemoryTape& tape);

private:
  std::filesystem::path m_path;
  size_t m_savedBlocks = 0;
  uint64_t m_savedBytes = 0;
};

}  // namespace cta::vtl
