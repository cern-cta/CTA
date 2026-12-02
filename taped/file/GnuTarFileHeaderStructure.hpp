/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>
#include <string>

namespace cta::tape::tapeFile {

/**
 * POSIX/GNU tar header (512 bytes). Used to read tapes written with GNU tar.
 */
class GnuTarHeader {
public:
  static constexpr size_t BLOCKSIZE = 512;
  // Largest tape record we accept (tar blocking factor * 512 bytes), e.g. tar -b 8192 writes 4 MiB records.
  // Note that cta-taped's BufferSizeBytes (default 5 MiB) must be >= the record size actually used on tape.
  static constexpr size_t MAX_TAPE_BLOCK_SIZE = 8 * 1024 * 1024;
  static constexpr size_t NAME_OFFSET = 0;
  static constexpr size_t SIZE_OFFSET = 124;
  static constexpr size_t CHKSUM_OFFSET = 148;
  static constexpr size_t TYPEFLAG_OFFSET = 156;
  static constexpr size_t MAGIC_OFFSET = 257;

  static constexpr char TYPE_REGULAR = '0';
  static constexpr char TYPE_REGULAR_ALT = '\0';
  static constexpr char TYPE_HARDLINK = '1';
  static constexpr char TYPE_SYMLINK = '2';
  static constexpr char TYPE_DIRECTORY = '5';
  static constexpr char TYPE_CONTIGUOUS = '7';
  static constexpr char TYPE_GNU_SPARSE = 'S';
  static constexpr char TYPE_GNU_LONGNAME = 'L';
  static constexpr char TYPE_GNU_LONGLINK = 'K';
  static constexpr char TYPE_GNU_VOLUME = 'V';
  static constexpr char TYPE_PAX_EXTENDED = 'x';
  static constexpr char TYPE_PAX_GLOBAL = 'g';

  std::string m_strName;
  char m_cTypeFlag = TYPE_REGULAR;
  uint64_t m_ui64FileSize = 0;
  bool m_bValid = false;

  static bool hasTarMagic(const uint8_t* data, size_t size);
  static bool isZeroBlock(const uint8_t* data, size_t size);
  static uint64_t paddedSize(uint64_t fileSize);

  /**
   * Decode one 512-byte tar header.
   * @return BLOCKSIZE on success
   */
  size_t decode(const uint8_t* data, size_t size);

  bool valid() const { return m_bValid; }
  bool isRegularFile() const;
  bool isMetadata() const;
  bool isVolume() const { return m_cTypeFlag == TYPE_GNU_VOLUME; }
  bool isSparse() const { return m_cTypeFlag == TYPE_GNU_SPARSE; }

private:
  static uint64_t parseOctal(const uint8_t* field, size_t length);
  static uint64_t parseSize(const uint8_t* field);
  static bool checksumMatches(const uint8_t* header);
};

}  // namespace cta::tape::tapeFile
