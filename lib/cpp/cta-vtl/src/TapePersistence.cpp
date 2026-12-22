/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "vtl/TapePersistence.hpp"

#include "common/exception/UserError.hpp"

#include <bit>
#include <fstream>
#include <span>
#include <stdexcept>
#include <system_error>
#include <utility>

namespace cta::vtl {
namespace {

// Version 3 uses little-endian integers. A zero-byte file represents a blank cartridge.
// File:  magic:u32, version:u32, one or more batches.
// Batch: encoded block bytes:u64, bitwise complement:u64, blocks, commit marker:u64.
// Block: payload bytes:u64, payload. A zero length denotes a file mark.
static_assert(std::endian::native == std::endian::little);
constexpr uint32_t k_magic = 0x43544150;
constexpr uint32_t k_version = 3;
constexpr uint64_t k_commit = 0x54494D4D4F434154;  // "TACOMMIT"
constexpr uint64_t k_fileHeaderSize = sizeof(k_magic) + sizeof(k_version);
constexpr uint64_t k_batchHeaderSize = 2 * sizeof(uint64_t);

uint64_t writeBatch(std::ofstream& out, std::span<const InMemoryTape::Block> blocks) {
  uint64_t size = 0;
  for (const auto& block : blocks) {
    size += sizeof(uint64_t) + block.data.size();
  }

  const auto write64 = [&](uint64_t value) { out.write(reinterpret_cast<const char*>(&value), sizeof(value)); };
  write64(size);
  // A damaged length could otherwise make a complete batch look like an interrupted append.
  write64(~size);
  for (const auto& block : blocks) {
    write64(block.data.size());
    out.write(block.data.data(), static_cast<std::streamsize>(block.data.size()));
  }
  write64(k_commit);
  return k_batchHeaderSize + size + sizeof(k_commit);
}

template<typename T>
T readInteger(std::ifstream& in) {
  T value;
  in.read(reinterpret_cast<char*>(&value), sizeof(value));
  return value;
}

void readBlocks(std::ifstream& in,
                uint64_t remaining,
                uint64_t capacity,
                uint64_t& payloadBytes,
                std::vector<InMemoryTape::Block>& blocks) {
  while (remaining > 0) {
    if (remaining < sizeof(uint64_t)) {
      throw std::runtime_error("truncated block size");
    }
    const auto size = readInteger<uint64_t>(in);
    remaining -= sizeof(uint64_t);
    if (size > remaining) {
      throw std::runtime_error("block size exceeds remaining data in batch");
    }
    remaining -= size;
    payloadBytes += size;
    if (payloadBytes > capacity) {
      // Count all committed bytes for the capacity diagnostic without allocating more blocks.
      in.seekg(static_cast<std::streamoff>(size), std::ios::cur);
      continue;
    }
    auto& block = blocks.emplace_back();
    block.remainingSpaceAfter = capacity - payloadBytes;
    block.data.resize(size);
    in.read(block.data.data(), static_cast<std::streamsize>(size));
  }
}

}  // namespace

void TapePersistence::invalidateOnOverwrite(size_t position) {
  if (position < m_savedBlocks) {
    // The next save must replace the file, even if the block count stays the same.
    m_savedBlocks = 0;
    m_savedBytes = 0;
  }
}

void TapePersistence::save(const InMemoryTape& tape) {
  const auto& blocks = tape.blocks();
  if (blocks.size() == m_savedBlocks) {
    return;
  }

  const bool replace = m_savedBytes == 0;
  const auto output = replace ? std::filesystem::path(m_path.string() + ".tmp") : m_path;
  try {
    if (!replace) {
      // A failed append leaves m_savedBytes at the last complete batch.
      // Truncate there before retrying so the same blocks cannot appear twice.
      const auto size = std::filesystem::file_size(m_path);
      if (size < m_savedBytes) {
        throw exception::Exception("Virtual tape shortened during write session: " + m_path.string());
      }
      if (size > m_savedBytes) {
        std::filesystem::resize_file(m_path, m_savedBytes);
      }
    }

    std::ofstream out;
    out.exceptions(std::ios::failbit | std::ios::badbit);
    out.open(output, std::ios::binary | (replace ? std::ios::trunc : std::ios::app));
    if (replace) {
      out.write(reinterpret_cast<const char*>(&k_magic), sizeof(k_magic));
      out.write(reinterpret_cast<const char*>(&k_version), sizeof(k_version));
    }
    const auto written = writeBatch(out, std::span(blocks).subspan(m_savedBlocks));
    out.close();
    if (replace) {
      std::filesystem::rename(output, m_path);
    }
    m_savedBytes = (replace ? k_fileHeaderSize : m_savedBytes) + written;
    m_savedBlocks = blocks.size();
  } catch (const std::system_error& error) {
    std::error_code ignored;
    if (replace && std::filesystem::is_regular_file(output, ignored)) {
      std::filesystem::remove(output, ignored);
    }
    throw exception::Exception("Cannot save virtual tape " + output.string() + ": " + error.what());
  }
}

InMemoryTape TapePersistence::load(uint64_t capacity) {
  InMemoryTape tape(capacity);
  std::vector<InMemoryTape::Block> blocks;
  uint64_t payloadBytes = 0;
  uint64_t offset = k_fileHeaderSize;
  try {
    const auto fileSize = std::filesystem::file_size(m_path);
    if (fileSize == 0) {
      return tape;
    }
    if (fileSize < k_fileHeaderSize) {
      throw std::runtime_error("truncated file header");
    }

    std::ifstream in;
    in.exceptions(std::ios::failbit | std::ios::badbit);
    in.open(m_path, std::ios::binary);
    if (readInteger<uint32_t>(in) != k_magic) {
      throw std::runtime_error("wrong magic");
    }
    const auto version = readInteger<uint32_t>(in);
    if (version != k_version) {
      throw exception::UserError("Unsupported virtual tape version " + std::to_string(version) + " in "
                                 + m_path.string() + "; recreate and label the test cartridge with version "
                                 + std::to_string(k_version));
    }

    while (fileSize - offset >= k_batchHeaderSize) {
      const auto batchSize = readInteger<uint64_t>(in);
      if (readInteger<uint64_t>(in) != ~batchSize || batchSize < sizeof(uint64_t)) {
        throw std::runtime_error("invalid batch header");
      }
      const auto available = fileSize - offset - k_batchHeaderSize;
      if (available < sizeof(k_commit) || batchSize > available - sizeof(k_commit)) {
        break;
      }
      readBlocks(in, batchSize, capacity, payloadBytes, blocks);
      if (readInteger<uint64_t>(in) != k_commit) {
        throw std::runtime_error("invalid batch commit marker");
      }
      offset += k_batchHeaderSize + batchSize + sizeof(k_commit);
    }

    // The first batch is published by rename. Only subsequent batches can be interrupted.
    if (offset == k_fileHeaderSize) {
      throw std::runtime_error("missing or incomplete first batch");
    }
    // External truncation of the last append is indistinguishable from an interrupted write.
    m_ignoredIncompleteBatch = offset < fileSize;
  } catch (const std::runtime_error& error) {
    throw exception::Exception("Cannot read virtual tape " + m_path.string() + ": " + error.what());
  }

  if (payloadBytes > capacity) {
    throw exception::UserError(m_path.string() + " contains " + std::to_string(payloadBytes)
                               + " bytes, exceeding the configured capacity of " + std::to_string(capacity)
                               + " bytes. Increase capacity_bytes for this media type to at least "
                               + std::to_string(payloadBytes) + ".");
  }
  m_savedBytes = offset;
  m_savedBlocks = blocks.size();
  tape.loadBlocks(std::move(blocks));
  return tape;
}

}  // namespace cta::vtl
