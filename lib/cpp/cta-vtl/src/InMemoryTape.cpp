/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "vtl/InMemoryTape.hpp"

#include "common/exception/Errnum.hpp"
#include "common/exception/Exception.hpp"

#include <algorithm>
#include <sstream>
#include <utility>

namespace cta::vtl {

InMemoryTape::InMemoryTape(uint64_t capacity) noexcept : m_capacity(capacity) {}

uint64_t InMemoryTape::getRemainingSpace(uint32_t pos) const {
  if (!pos) {
    return m_capacity;
  }
  return m_blocks[pos - 1].remainingSpaceAfter;
}

void InMemoryTape::loadBlocks(std::vector<Block> blocks) {
  m_blocks = std::move(blocks);
  markClean();
  rewind();
}

void InMemoryTape::positionToLogicalObject(uint32_t blockId) {
  if (blockId > m_blocks.size()) {
    throw cta::exception::Exception("InMemoryTape: trying to position beyond the end of data");
  }
  m_currentPosition = blockId;
}

void InMemoryTape::rewind() {
  m_currentPosition = 0;
}

void InMemoryTape::spaceToEOM() {
  m_currentPosition = m_blocks.size();
}

void InMemoryTape::spaceFileMarksBackwards(size_t count) {
  auto position = m_currentPosition;
  while (position > 0 && count > 0) {
    --position;
    if (m_blocks[position].data.empty()) {
      --count;
    }
  }
  if (count) {
    throw cta::exception::Exception("InMemoryTape::spaceFileMarksBackwards: not enough file marks before position "
                                    + std::to_string(m_currentPosition));
  }
  // Leave the position on the requested file mark so the caller can read it.
  m_currentPosition = position;
}

void InMemoryTape::spaceFileMarksForward(size_t count) {
  auto position = m_currentPosition;
  while (position < m_blocks.size() && count > 0) {
    if (m_blocks[position].data.empty()) {
      --count;
    }
    ++position;
  }
  if (count) {
    throw cta::exception::Errnum(EIO, "Failed InMemoryTape::spaceFileMarksForward");
  }
  m_currentPosition = position;
}

void InMemoryTape::resizeForWrite(size_t count) {
  // A write replaces everything from the current position to the end of the tape.
  m_blocks.resize(m_currentPosition + count);
  m_firstModifiedBlock = std::min<size_t>(m_firstModifiedBlock, m_currentPosition);
}

void InMemoryTape::writeFileMarks(size_t count) {
  if (count == 0) {
    return;
  }
  resizeForWrite(count);
  for (size_t i = 0; i < count; ++i) {
    m_blocks.at(m_currentPosition).data.clear();
    m_blocks.at(m_currentPosition).remainingSpaceAfter = getRemainingSpace(m_currentPosition);
    m_currentPosition++;
  }
}

void InMemoryTape::writeBlock(const void* data, size_t count) {
  const auto remaining = getRemainingSpace(m_currentPosition);
  if (count > remaining) {
    throw cta::exception::Errnum(ENOSPC, "Error in cta::vtl::InMemoryTape::writeBlock");
  }

  // Copy the payload before resizing so a failed allocation leaves the tape intact.
  Block block {.data = std::string(static_cast<const char*>(data), count), .remainingSpaceAfter = remaining - count};
  resizeForWrite(1);
  m_blocks.at(m_currentPosition) = std::move(block);
  m_currentPosition++;
}

ssize_t InMemoryTape::readBlock(void* data, size_t count) {
  if (m_currentPosition >= m_blocks.size()) {
    throw cta::exception::Exception("InMemoryTape::readBlock: position " + std::to_string(m_currentPosition)
                                    + " is beyond end of tape (size " + std::to_string(m_blocks.size()) + ")");
  }
  if (count < m_blocks[m_currentPosition].data.size()) {
    throw cta::exception::Exception("Block size too small in InMemoryTape::readBlock");
  }
  size_t bytes_copied =
    m_blocks[m_currentPosition].data.copy(static_cast<char*>(data), m_blocks[m_currentPosition].data.size());
  m_currentPosition++;
  return bytes_copied;
}

void InMemoryTape::readExactBlock(void* data, size_t count, const std::string& context) {
  if (m_currentPosition >= m_blocks.size()) {
    throw cta::exception::Exception("InMemoryTape::readExactBlock: position " + std::to_string(m_currentPosition)
                                    + " is beyond end of tape" + (context.empty() ? "" : " (" + context + ")"));
  }
  if (count != m_blocks[m_currentPosition].data.size()) {
    std::stringstream exc;
    exc << "Wrong block size in InMemoryTape::readExactBlock. Expected: " << count
        << " Found: " << m_blocks[m_currentPosition].data.size() << " Position: " << m_currentPosition;
    if (!context.empty()) {
      exc << " Context: " << context;
    }
    throw cta::exception::Exception(exc.str());
  }
  if (count != m_blocks[m_currentPosition].data.copy(static_cast<char*>(data), count)) {
    throw cta::exception::Exception("Failed InMemoryTape::readExactBlock");
  }
  m_currentPosition++;
}

void InMemoryTape::readFileMark(const std::string& context) {
  if (m_currentPosition >= m_blocks.size()) {
    throw cta::exception::Exception("InMemoryTape::readFileMark: position " + std::to_string(m_currentPosition)
                                    + " is beyond end of tape" + (context.empty() ? "" : " (" + context + ")"));
  }
  if (!m_blocks[m_currentPosition].data.empty()) {
    throw cta::exception::Exception("Failed InMemoryTape::readFileMark: expected file mark at position "
                                    + std::to_string(m_currentPosition)
                                    + (context.empty() ? "" : " (" + context + ")"));
  }
  m_currentPosition++;
}

bool InMemoryTape::isAtBOT() const {
  return m_currentPosition == 0;
}

bool InMemoryTape::isAtEOD() const {
  return m_currentPosition == m_blocks.size();
}

bool InMemoryTape::isTapeBlank() const {
  return m_blocks.empty();
}

}  // namespace cta::vtl
