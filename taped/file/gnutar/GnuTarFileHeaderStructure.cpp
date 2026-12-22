/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "taped/file/gnutar/GnuTarFileHeaderStructure.hpp"

#include "taped/file/Exceptions.hpp"

#include <cstring>
#include <sstream>

namespace cta::tape::tapeFile {

bool GnuTarHeader::hasTarMagic(const uint8_t* data, size_t size) {
  if (size < MAGIC_OFFSET + 5) {
    return false;
  }
  return std::memcmp(data + MAGIC_OFFSET, "ustar", 5) == 0;
}

bool GnuTarHeader::isZeroBlock(const uint8_t* data, size_t size) {
  if (size < BLOCKSIZE) {
    return false;
  }
  for (size_t i = 0; i < BLOCKSIZE; ++i) {
    if (data[i] != 0) {
      return false;
    }
  }
  return true;
}

uint64_t GnuTarHeader::paddedSize(uint64_t fileSize) {
  const uint64_t remainder = fileSize % BLOCKSIZE;
  if (remainder == 0) {
    return fileSize;
  }
  return fileSize + (BLOCKSIZE - remainder);
}

uint64_t GnuTarHeader::parseOctal(const uint8_t* field, size_t length) {
  uint64_t value = 0;
  size_t i = 0;
  while (i < length && (field[i] == ' ' || field[i] == '\0')) {
    ++i;
  }
  for (; i < length; ++i) {
    const char ch = static_cast<char>(field[i]);
    if (ch == '\0' || ch == ' ') {
      break;
    }
    if (ch < '0' || ch > '7') {
      throw TapeFormatError("[GnuTarHeader::parseOctal] invalid octal digit in tar header");
    }
    value = (value << 3) + static_cast<uint64_t>(ch - '0');
  }
  return value;
}

uint64_t GnuTarHeader::parseSize(const uint8_t* field) {
  // GNU base-256 encoding: high bit of the first byte is set.
  if ((field[0] & 0x80) != 0) {
    uint64_t value = 0;
    for (size_t i = 1; i < 12; ++i) {
      value = (value << 8) | field[i];
    }
    return value;
  }
  return parseOctal(field, 12);
}

bool GnuTarHeader::checksumMatches(const uint8_t* header) {
  uint32_t unsignedSum = 0;
  int32_t signedSum = 0;
  for (size_t i = 0; i < BLOCKSIZE; ++i) {
    const uint8_t stored = (i >= CHKSUM_OFFSET && i < CHKSUM_OFFSET + 8) ? static_cast<uint8_t>(' ') : header[i];
    unsignedSum += stored;
    signedSum += static_cast<int8_t>(stored);
  }
  const uint64_t recorded = parseOctal(header + CHKSUM_OFFSET, 8);
  return recorded == unsignedSum || recorded == static_cast<uint32_t>(signedSum);
}

size_t GnuTarHeader::decode(const uint8_t* data, size_t size) {
  m_bValid = false;
  if (size < BLOCKSIZE) {
    std::ostringstream ex_str;
    ex_str << "[GnuTarHeader::decode] data block smaller than a tar header: " << size;
    throw TapeFormatError(ex_str.str());
  }
  if (isZeroBlock(data, size)) {
    return 0;
  }
  if (!hasTarMagic(data, size)) {
    throw TapeFormatError("[GnuTarHeader::decode] missing ustar magic; not a GNU/POSIX tar header");
  }
  if (!checksumMatches(data)) {
    throw TapeFormatError("[GnuTarHeader::decode] tar header checksum mismatch");
  }

  m_strName.assign(reinterpret_cast<const char*>(data + NAME_OFFSET), 100);
  const auto nul = m_strName.find('\0');
  if (nul != std::string::npos) {
    m_strName.resize(nul);
  }
  m_cTypeFlag = static_cast<char>(data[TYPEFLAG_OFFSET]);
  m_ui64FileSize = parseSize(data + SIZE_OFFSET);
  m_bValid = true;
  return BLOCKSIZE;
}

bool GnuTarHeader::isRegularFile() const {
  return m_cTypeFlag == TYPE_REGULAR || m_cTypeFlag == TYPE_REGULAR_ALT || m_cTypeFlag == TYPE_CONTIGUOUS;
}

bool GnuTarHeader::isMetadata() const {
  return m_cTypeFlag == TYPE_GNU_LONGNAME || m_cTypeFlag == TYPE_GNU_LONGLINK || m_cTypeFlag == TYPE_GNU_VOLUME
         || m_cTypeFlag == TYPE_PAX_EXTENDED || m_cTypeFlag == TYPE_PAX_GLOBAL || m_cTypeFlag == TYPE_DIRECTORY
         || m_cTypeFlag == TYPE_HARDLINK || m_cTypeFlag == TYPE_SYMLINK;
}

}  // namespace cta::tape::tapeFile
