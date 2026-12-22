/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "vtl/InMemoryTape.hpp"

#include <filesystem>
#include <utility>

namespace cta::vtl {

/// @brief Persists an InMemoryTape in a single .tape file for one cartridge session.
/// Only one session may write to the cartridge at a time.
class TapePersistence {
public:
  explicit TapePersistence(std::filesystem::path path) : m_path(std::move(path)) {}

  const std::filesystem::path& path() const { return m_path; }

  /// @brief Load complete batches and ignore an incomplete final append.
  /// The file remains unchanged until the next save.
  InMemoryTape load(uint64_t capacity);

  bool ignoredIncompleteBatch() const { return m_ignoredIncompleteBatch; }

  /// Call after each successful block or file mark write with the position where the write started.
  void invalidateOnOverwrite(size_t position);

  /// @brief Append new blocks and file marks as one batch.
  /// The first save and writes over previously saved blocks require atomic replacement of the entire file.
  void save(const InMemoryTape& tape);

private:
  std::filesystem::path m_path;
  size_t m_savedBlocks = 0;
  uint64_t m_savedBytes = 0;
  bool m_ignoredIncompleteBatch = false;
};

}  // namespace cta::vtl
