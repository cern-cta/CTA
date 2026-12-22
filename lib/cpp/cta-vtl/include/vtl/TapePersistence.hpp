/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "vtl/InMemoryTape.hpp"

#include <filesystem>
#include <iosfwd>
#include <string_view>
#include <utility>
#include <vector>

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
  /// Decode one batch and count its payload towards the cartridge capacity.
  void readBlocks(std::ifstream& in,
                  uint64_t remaining,
                  uint64_t capacity,
                  uint64_t& payloadBytes,
                  std::vector<InMemoryTape::Block>& blocks) const;

  [[noreturn]] void throwInvalidTape(std::string_view reason) const;

  std::filesystem::path m_path;
  size_t m_savedBlocks = 0;
  uint64_t m_savedBytes = 0;
};

}  // namespace cta::vtl
