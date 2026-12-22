/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>
#include <limits>
#include <string>
#include <sys/types.h>
#include <vector>

namespace cta::vtl {

/// In-memory block stream with file marks, positioning and finite tape capacity.
class InMemoryTape {
public:
  // One logical record on the simulated tape.  A file mark has an empty data
  // string; a data block has non-empty data.
  struct Block {
    std::string data;
    uint64_t remainingSpaceAfter = 0;
  };

  explicit InMemoryTape(uint64_t capacity = std::numeric_limits<uint64_t>::max()) noexcept;

  // Block positioning
  void positionToLogicalObject(uint32_t blockId);

  uint32_t position() const { return m_currentPosition; }

  // Tape movement
  void rewind();
  void spaceToEOM();
  void spaceFileMarksBackwards(size_t count);
  void spaceFileMarksForward(size_t count);

  // Tape I/O
  void writeFileMarks(size_t count);
  void writeBlock(const void* data, size_t count);
  ssize_t readBlock(void* data, size_t count);
  void readExactBlock(void* data, size_t count, const std::string& context);
  void readFileMark(const std::string& context);

  // Tape state queries
  bool isAtBOT();
  bool isAtEOD();
  bool isTapeBlank();

  // Block contents and modification tracking.
  const std::vector<Block>& blocks() const { return m_blocks; }

  void loadBlocks(std::vector<Block> blocks);

  /// @brief Return the lowest index of any block modified since the last load or successful save.
  /// Return the block count if no blocks have changed.
  size_t firstModifiedBlock() const { return m_firstModifiedBlock; }

  void markClean() { m_firstModifiedBlock = m_blocks.size(); }

private:
  std::vector<Block> m_blocks;
  size_t m_firstModifiedBlock = 0;
  uint32_t m_currentPosition = 0;
  uint64_t m_capacity;

  void resizeForWrite(size_t count);

  uint64_t getRemainingSpace(uint32_t pos) const;
};

}  // namespace cta::vtl
