/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "taped/file/gnutar/GnuTarReadSession.hpp"

#include "taped/drive/DriveInterface.hpp"
#include "taped/file/Exceptions.hpp"
#include "taped/file/HeaderChecker.hpp"
#include "taped/file/gnutar/GnuTarFileHeaderStructure.hpp"

#include <cstdint>
#include <sstream>
#include <vector>

namespace cta::tape::tapeFile {

GnuTarReadSession::GnuTarReadSession(drive::DriveInterface& drive, const daemon::VolumeInfo& volInfo, const bool useLbp)
    : ReadSession(drive, volInfo, useLbp) {
  m_drive.rewind();
  m_drive.disableLogicalBlockProtection();
  m_detectedLbp = false;

  // Sanity check: the first tape record must start with a GNU/POSIX tar header
  std::vector<uint8_t> data(GnuTarHeader::MAX_TAPE_BLOCK_SIZE);
  const auto bytesRead = m_drive.readBlock(data.data(), data.size());
  if (bytesRead < static_cast<ssize_t>(GnuTarHeader::BLOCKSIZE)) {
    std::ostringstream ex_str;
    ex_str << "[GnuTarReadSession] too few bytes read from the first tape block: " << bytesRead;
    throw TapeFormatError(ex_str.str());
  }
  if (!GnuTarHeader::hasTarMagic(data.data(), static_cast<size_t>(bytesRead))) {
    throw TapeFormatError("[GnuTarReadSession] first tape block is not a GNU/POSIX tar header");
  }
  // If the archive was written with "tar -V <label>", the volume label must match the VID
  if (data[GnuTarHeader::TYPEFLAG_OFFSET] == GnuTarHeader::TYPE_GNU_VOLUME) {
    GnuTarHeader header;
    header.decode(data.data(), static_cast<size_t>(bytesRead));
    HeaderChecker::checkGnuTarVolume(header, volInfo.vid);
  }

  // Go back to BOT: we are now at the beginning of fSeq 1 (the ReadSession defaults), which is block ID 0
  m_drive.rewind();
  setCurrentBlockId(0);
}

}  // namespace cta::tape::tapeFile
