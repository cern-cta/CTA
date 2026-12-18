/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "taped/file/cta/CtaReadSession.hpp"

#include "taped/file/Exceptions.hpp"
#include "taped/file/HeaderChecker.hpp"
#include "taped/file/Structures.hpp"

#include <memory>
#include <string>

namespace cta::tape::tapeFile {

CtaReadSession::CtaReadSession(drive::DriveInterface& drive, const daemon::VolumeInfo& volInfo, const bool useLbp)
    : ReadSession(drive, volInfo, useLbp) {
  m_drive.rewind();
  m_drive.disableLogicalBlockProtection();
  {
    VOL1 vol1;
    m_drive.readExactBlock(reinterpret_cast<void*>(&vol1), sizeof(vol1), "[ReadSession::ReadSession()] - Reading VOL1");
    switch (vol1.getLBPMethod()) {
      case SCSI::logicBlockProtectionMethod::CRC32C:
        m_detectedLbp = true;
        if (m_useLbp) {
          m_drive.enableCRC32CLogicalBlockProtectionReadOnly();
        } else {
          m_drive.disableLogicalBlockProtection();
        }
        break;
      case SCSI::logicBlockProtectionMethod::ReedSolomon:
        throw cta::exception::Exception("In ReadSession::ReadSession(): "
                                        "ReedSolomon LBP method not supported");
      case SCSI::logicBlockProtectionMethod::DoNotUse:
        m_drive.disableLogicalBlockProtection();
        m_detectedLbp = false;
        break;
      default:
        throw cta::exception::Exception("In ReadSession::ReadSession(): unknown LBP method");
    }
  }

  // from this point the right LBP mode should be set or not set
  m_drive.rewind();
  {
    VOL1 vol1;
    m_drive.readExactBlock(reinterpret_cast<void*>(&vol1), sizeof(vol1), "[ReadSession::ReadSession()] - Reading VOL1");
    try {
      vol1.verify();
    } catch (std::exception& e) {
      throw TapeFormatError(e.what());
    }
    HeaderChecker::checkVOL1(vol1, volInfo.vid);
    // after which we are at the end of VOL1 header
    // (i.e. beginning of HDR1 of the first file) on success, or at BOT in case of exception
    setCurrentBlockId(1);
  }
}

}  // namespace cta::tape::tapeFile
