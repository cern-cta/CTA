/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "TapeLabelCmd.hpp"

#include "TapeLabelCmdLineArgs.hpp"
#include "catalogue/Catalogue.hpp"
#include "catalogue/CatalogueFactory.hpp"
#include "catalogue/CatalogueFactoryFactory.hpp"
#include "common/Constants.hpp"
#include "common/process/ProcessCap.hpp"
#include "common/utils/utils.hpp"
#include "mediachanger-client/LibrarySlotParser.hpp"
#include "mediachanger-client/MediaChangerFactory.hpp"
#include "rdbms/Login.hpp"
#include "runtime/config/ConfigLoader.hpp"
#include "taped/TapedConfig.hpp"
#include "taped/TapedUtils.hpp"
#include "taped/drive/DriveFactory.hpp"
#include "taped/file/Exceptions.hpp"
#include "taped/file/HeaderChecker.hpp"
#include "taped/file/LabelSession.hpp"
#include "taped/file/Structures.hpp"

#include <chrono>

namespace cta::tape::tapelabel {

//------------------------------------------------------------------------------
// exceptionThrowingMain
//------------------------------------------------------------------------------
int TapeLabelCmd::exceptionThrowingMain(const int argc, char* const* const argv) {
#ifdef CTA_TAPE_LABEL_ASAN
  // File capabilities clear dumpability; LSan needs it to inspect this process at exit.
  cta::utils::setDumpableProcessAttribute(true);
#endif

  const TapeLabelCmdLineArgs cmdLineArgs(argc, argv);

  if (cmdLineArgs.help) {
    printUsage(m_out);
    return 0;
  }

  if (!cmdLineArgs.m_debug) {
    m_log.setLogMask("WARNING");
  }

  if (cmdLineArgs.m_force) {
    m_force = true;
  } else {
    m_force = false;
  }
  std::vector<cta::log::Param> params;
  params.emplace_back("userName", getUsername());
  params.emplace_back("tapeVid", cmdLineArgs.m_vid);
  params.emplace_back("tapeOldLabel", cmdLineArgs.m_oldLabel);
  params.emplace_back("force", boolToStr(m_force));
  params.emplace_back("tapeLoadTimeout", cmdLineArgs.m_tapeLoadTimeout);
  m_log(cta::log::INFO, "Label session started", params);

  readAndSetConfiguration(getUsername(), cmdLineArgs.m_vid, cmdLineArgs.m_oldLabel, cmdLineArgs.m_unitName);

  m_catalogue->Tape()->checkTapeForLabel(m_vid);

  std::unique_ptr<cta::tape::drive::DriveInterface> drivePtr = createDrive();
  cta::tape::drive::DriveInterface& drive = *drivePtr.get();

  // The label to be written without encryption
  m_encryptionControl.disable(drive);

  if (!isDriveSupportLbp(drive)) {
    m_log(cta::log::WARNING, "Drive does not support LBP", params);
    m_driveSupportLbp = false;
  } else {
    m_driveSupportLbp = true;
  };

  mountTape(m_vid);
  waitUntilTapeLoaded(drive, cmdLineArgs.m_tapeLoadTimeout);

  int returnCode = 0;
  if (drive.isWriteProtected()) {
    m_log(cta::log::ERR, "Cannot label the tape because it is write-protected", params);
    returnCode = 1;
  } else {
    try {
      rewindDrive(drive);
      // If the user is trying to label a non-empty tape
      if (!drive.isTapeBlank()) {
        if (m_force) {
          m_log(cta::log::WARNING, "Label a non-empty tape with force option", params);
          setLbpMode(drive, m_useLbp, m_driveSupportLbp);
          writeTapeLabel(drive, m_useLbp, m_driveSupportLbp);
        } else {
          if (m_oldLabel.empty()) {
            m_log(cta::log::WARNING, "Label a non-empty tape without the oldLabel option", params);
            checkTapeLabel(drive, m_vid);  // oldLabel is not set assume it is the same as VID
            setLbpMode(drive, m_useLbp, m_driveSupportLbp);
            writeTapeLabel(drive, m_useLbp, m_driveSupportLbp);
          } else {
            checkTapeLabel(drive, m_oldLabel);
            setLbpMode(drive, m_useLbp, m_driveSupportLbp);
            writeTapeLabel(drive, m_useLbp, m_driveSupportLbp);
          }
        }
        // Else the labeling can go ahead
      } else {
        setLbpMode(drive, m_useLbp, m_driveSupportLbp);
        writeTapeLabel(drive, m_useLbp, m_driveSupportLbp);
      }
    } catch (cta::exception::Exception& ne) {
      params.emplace_back("tapeLabelError", ne.getMessage().str());
      m_log(cta::log::ERR, "Label session failed to label the tape", params);
      returnCode = 1;
    }
  }
  unloadTape(m_vid, drive);
  dismountTape(m_vid);
  drive.disableLogicalBlockProtection();
  if (!returnCode) {
    m_catalogue->Tape()->tapeLabelled(m_vid, m_unitName);
  }
  return returnCode;
}

//------------------------------------------------------------------------------
// isDriveSupportLbp
//------------------------------------------------------------------------------
bool TapeLabelCmd::isDriveSupportLbp(cta::tape::drive::DriveInterface& drive) const {
  cta::tape::drive::deviceInfo devInfo = drive.getDeviceInfo();
  if (devInfo.isPIsupported) {  //drive supports LBP
    return true;
  } else {
    return false;
  }
}

//------------------------------------------------------------------------------
// setLbpMode
//------------------------------------------------------------------------------
void TapeLabelCmd::setLbpMode(cta::tape::drive::DriveInterface& drive, const bool useLbp, const bool driveSupportLbp) {
  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", m_vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("force", boolToStr(m_force));

  if (useLbp) {
    if (driveSupportLbp) {
      // only crc32c lbp mode is supported
      drive.enableCRC32CLogicalBlockProtectionReadWrite();
      m_log(cta::log::INFO, "Label session enabling LBP on drive", params);
    } else {
      drive.disableLogicalBlockProtection();
      m_log(cta::log::WARNING, "Label session disabling LBP on not supported drive", params);
    }
  } else {
    drive.disableLogicalBlockProtection();
    m_log(cta::log::INFO, "Label session disabling LBP on drive", params);
  }
}

//------------------------------------------------------------------------------
// writeTapeLabel
//------------------------------------------------------------------------------
void TapeLabelCmd::writeTapeLabel(cta::tape::drive::DriveInterface& drive,
                                  const bool useLbp,
                                  const bool driveSupportLbp) {
  if (useLbp && driveSupportLbp) {
    writeLabelWithLbpToTape(drive);
  } else {
    writeLabelToTape(drive);
  }
}

//------------------------------------------------------------------------------
// checkTapeLabel
//------------------------------------------------------------------------------
void TapeLabelCmd::checkTapeLabel(cta::tape::drive::DriveInterface& drive, const std::string& labelToCheck) {
  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", m_vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("force", boolToStr(m_force));
  m_log(cta::log::INFO, "Label session checking non empty tape", params);

  if (drive.isTapeBlank()) {
    cta::exception::Exception ex;
    ex.getMessage() << "[TapeLabelCmd::checkTapeLabel()] - Tape is blank, "
                       "cannot proceed with checking the tape";
    throw ex;
  }

  drive.disableLogicalBlockProtection();
  {
    cta::tape::tapeFile::VOL1 vol1;
    drive.readExactBlock((void*) &vol1, sizeof(vol1), "[TapeLabelCmd::checkTapeLabel] - Reading VOL1");
    switch (vol1.getLBPMethod()) {
      case cta::tape::SCSI::logicBlockProtectionMethod::CRC32C:
        if (m_useLbp) {
          setLbpMode(drive, m_useLbp, m_driveSupportLbp);
        } else {
          cta::exception::Exception ex;
          ex.getMessage() << "[TapeLabelCmd::checkTapeLabel()] - Tape "
                             "labeled with crc32c logical block protection but cta-tape-label "
                             "started without LBP support";
          throw ex;
        }
        break;
      case cta::tape::SCSI::logicBlockProtectionMethod::ReedSolomon:
        throw cta::exception::Exception("In TapeLabelCmd::checkTapeLabel(): "
                                        "ReedSolomon LBP method not supported");
      case cta::tape::SCSI::logicBlockProtectionMethod::DoNotUse:
        drive.disableLogicalBlockProtection();
        break;
      default:
        throw cta::exception::Exception("In TapeLabelCmd::checkTapeLabel(): unknown LBP method");
    }
  }
  // from this point the right LBP mode should be set or not set
  drive.rewind();
  {
    cta::tape::tapeFile::VOL1 vol1;
    drive.readExactBlock((void*) &vol1, sizeof(vol1), "[TapeLabelCmd::checkTapeLabel()] - Reading VOL1");
    try {
      vol1.verify();
    } catch (std::exception& e) {
      throw cta::tape::tapeFile::TapeFormatError(e.what());
    }
    cta::tape::tapeFile::HeaderChecker::checkVOL1(
      vol1,
      labelToCheck);  // now we know that we are going to check the correct tape
  }
  drive.rewind();
  params.emplace_back("tapeLabel", labelToCheck);
  m_log(cta::log::INFO, "Label session successfully checked non empty tape", params);
}

//------------------------------------------------------------------------------
// dismountTape
//------------------------------------------------------------------------------
void TapeLabelCmd::dismountTape(const std::string& vid) {
  const auto librarySlot = cta::mediachanger::LibrarySlotParser::parse(m_rawLibrarySlot);

  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", m_vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("librarySlot", librarySlot.str());
  params.emplace_back("force", boolToStr(m_force));

  try {
    m_log(cta::log::INFO, "Label session dismounting tape", params);
    m_mc->dismountTape(vid, librarySlot);
    m_log(cta::log::INFO, "Label session dismounted tape", params);
  } catch (cta::exception::Exception& ne) {
    cta::exception::Exception ex;
    ex.getMessage() << "Label session failed to dismount tape: " << ne.getMessage().str();
    throw ex;
  }
}

//------------------------------------------------------------------------------
// writeLabelWithLbpToTape
//------------------------------------------------------------------------------
void TapeLabelCmd::writeLabelWithLbpToTape(cta::tape::drive::DriveInterface& drive) {
  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", m_vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("force", boolToStr(m_force));

  if (!m_useLbp) {
    m_log(cta::log::WARNING, "LBP mode mismatch. Force labeling with LBP.", params);
  }
  m_log(cta::log::INFO, "Label session is writing label with LBP to tape", params);
  cta::tape::tapeFile::LabelSession::label(&drive, m_vid, true);
  m_log(cta::log::INFO, "Label session has written label with LBP to tape", params);
}

//------------------------------------------------------------------------------
// writeLabelToTape
//------------------------------------------------------------------------------
void TapeLabelCmd::writeLabelToTape(cta::tape::drive::DriveInterface& drive) {
  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", m_vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("force", boolToStr(m_force));

  if (m_useLbp) {
    m_log(cta::log::WARNING, "LBP mode mismatch. Force labeling without LBP.", params);
  }
  m_log(cta::log::INFO, "Label session is writing label to tape", params);
  cta::tape::tapeFile::LabelSession::label(&drive, m_vid, false);
  m_log(cta::log::INFO, "Label session has written label to tape", params);
}

//------------------------------------------------------------------------------
// unloadTape
//------------------------------------------------------------------------------
void TapeLabelCmd::unloadTape([[maybe_unused]] const std::string& vid, cta::tape::drive::DriveInterface& drive) {
  const auto librarySlot = cta::mediachanger::LibrarySlotParser::parse(m_rawLibrarySlot);

  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", m_vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("librarySlot", librarySlot.str());
  params.emplace_back("force", boolToStr(m_force));

  try {
    m_log(cta::log::INFO, "Label session unloading tape", params);
    drive.unloadTape();
    m_log(cta::log::INFO, "Label session unloaded tape", params);
  } catch (cta::exception::Exception& ne) {
    cta::exception::Exception ex;
    ex.getMessage() << "Label session failed to unload tape: " << ne.getMessage().str();
    throw ex;
  }
}

//------------------------------------------------------------------------------
// rewindDrive
//------------------------------------------------------------------------------
void TapeLabelCmd::rewindDrive(cta::tape::drive::DriveInterface& drive) {
  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", m_vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("force", boolToStr(m_force));

  m_log(cta::log::INFO, "Label session rewinding tape", params);
  drive.rewind();
  m_log(cta::log::INFO, "Label session successfully rewound tape", params);
}

//------------------------------------------------------------------------------
// setProcessCapabilities
//------------------------------------------------------------------------------
void TapeLabelCmd::setProcessCapabilities(const std::string& capabilities) {
  cta::server::ProcessCap::setProcText(capabilities);
  std::vector<cta::log::Param> params;
  params.emplace_back("capabilities", capabilities);
  m_log(cta::log::INFO, "Label session set process capabilities", params);
}

//------------------------------------------------------------------------------
// readConfiguration
//------------------------------------------------------------------------------
void TapeLabelCmd::readAndSetConfiguration(const std::string& userName,
                                           const std::string& vid,
                                           const std::string& oldLabel,
                                           const std::optional<std::string>& unitName) {
  m_vid = vid;
  m_oldLabel = oldLabel;
  m_userName = userName;

  // Read taped config file
  auto configFilePath = cta::taped::utils::getFirstTapedConfigPath(unitName);
  auto tapedConfig = runtime::loadFromToml<cta::tape::daemon::TapedConfig>(configFilePath, false);

  // Configure drive
  m_devFilename = tapedConfig.drive.device;
  m_rawLibrarySlot = tapedConfig.drive.control_path;
  m_logicalLibrary = tapedConfig.drive.logical_library_name;
  m_unitName = tapedConfig.drive.name;

  const cta::common::dataStructures::DriveInfo driveInfo(m_unitName,
                                                         cta::utils::getShortHostname(),
                                                         m_logicalLibrary,
                                                         m_devFilename,
                                                         m_rawLibrarySlot);
  // Labeling initializes virtual media without simulating robot transport time.
  m_mc = cta::mediachanger::createMediaChanger(driveInfo,
                                               tapedConfig.rmcd.host,
                                               tapedConfig.rmcd.port,
                                               tapedConfig.rmcd.request_timeout_secs,
                                               tapedConfig.rmcd.request_attempts,
                                               m_log,
                                               /*simulateMountDelay=*/false);

  // Configure catalogue
  const cta::rdbms::Login catalogueLogin = cta::rdbms::Login::parseFile(CATALOGUE_CONFIG_PATH);
  const uint64_t nbConns = 1;
  const uint64_t nbArchiveFileListingConns = 0;
  auto catalogueFactory =
    cta::catalogue::CatalogueFactoryFactory::create(m_log, catalogueLogin, nbConns, nbArchiveFileListingConns);
  m_catalogue = catalogueFactory->create();

  std::vector<cta::log::Param> params;
  params.emplace_back("catalogueDbType", catalogueLogin.dbTypeToString(catalogueLogin.dbType));
  params.emplace_back("connectionString", catalogueLogin.connectionString);
  params.emplace_back("devFilename", m_devFilename);
  params.emplace_back("rawLibrarySlot", m_rawLibrarySlot);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("unitName", m_unitName);
  m_log(cta::log::INFO, "Label session read configuration", params);
}

//------------------------------------------------------------------------------
// mountTape
//------------------------------------------------------------------------------
void TapeLabelCmd::mountTape(const std::string& vid) {
  const auto librarySlot = cta::mediachanger::LibrarySlotParser::parse(m_rawLibrarySlot);

  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("librarySlot", librarySlot.str());
  params.emplace_back("force", boolToStr(m_force));

  m_log(cta::log::INFO, "Label session mounting tape", params);
  m_mc->mountTapeReadWrite(vid, librarySlot);
  m_log(cta::log::INFO, "Label session mounted tape", params);
}

//------------------------------------------------------------------------------
// createDrive
//------------------------------------------------------------------------------
std::unique_ptr<cta::tape::drive::DriveInterface> TapeLabelCmd::createDrive() {
  const cta::common::dataStructures::DriveInfo driveInfo(m_unitName,
                                                         cta::utils::getShortHostname(),
                                                         m_logicalLibrary,
                                                         m_devFilename,
                                                         m_rawLibrarySlot);
  // Only hardware access requires raw SCSI permissions.
  if (!driveInfo.isVirtual()) {
    setProcessCapabilities("cap_sys_rawio+ep");
  }
  return cta::tape::drive::createDrive(driveInfo, m_sysWrapper);
}

//------------------------------------------------------------------------------
// waitUntilTapeLoaded
//------------------------------------------------------------------------------
void TapeLabelCmd::waitUntilTapeLoaded(cta::tape::drive::DriveInterface& drive, const int timeoutSecond) {
  std::vector<cta::log::Param> params;
  params.emplace_back("userName", m_userName);
  params.emplace_back("tapeVid", m_vid);
  params.emplace_back("tapeOldLabel", m_oldLabel);
  params.emplace_back("tapeDrive", m_unitName);
  params.emplace_back("logicalLibrary", m_logicalLibrary);
  params.emplace_back("useLbp", boolToStr(m_useLbp));
  params.emplace_back("driveSupportLbp", boolToStr(m_driveSupportLbp));
  params.emplace_back("force", boolToStr(m_force));

  try {
    m_log(cta::log::INFO, "Label session loading tape", params);
    drive.waitUntilTapeLoaded(std::chrono::seconds(timeoutSecond), /*retryWhenAbsent=*/true);
    m_log(cta::log::INFO, "Label session loaded tape", params);
  } catch (cta::exception::Exception& ne) {
    cta::exception::Exception ex;
    ex.getMessage() << "Failed to wait for tape to be loaded: " << ne.getMessage().str();
    throw ex;
  }
}

//------------------------------------------------------------------------------
// boolToStr
//------------------------------------------------------------------------------
const char* TapeLabelCmd::boolToStr(const bool value) const {
  return value ? "true" : "false";
}

//------------------------------------------------------------------------------
// printUsage
//------------------------------------------------------------------------------
void TapeLabelCmd::printUsage(std::ostream& os) {
  TapeLabelCmdLineArgs::printUsage(os);
}

}  // namespace cta::tape::tapelabel
