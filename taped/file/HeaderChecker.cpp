/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "HeaderChecker.hpp"

#include "Exceptions.hpp"
#include "Structures.hpp"
#include "scheduler/RetrieveJob.hpp"
#include "taped/drive/DriveInterface.hpp"
#include "taped/file/gnutar/GnuTarFileHeaderStructure.hpp"
#include "taped/file/osm/OsmFileStructure.hpp"
#include "taped/session/VolumeInfo.hpp"

#include <memory>
#include <sstream>
#include <string>
#include <vector>

namespace cta::tape::tapeFile {

void HeaderChecker::checkVOL1(const VOL1& vol1, const std::string& volId) {
  if (vol1.getVSN().compare(volId)) {
    std::ostringstream ex_str;
    ex_str << "[HeaderChecker::checkVOL1()] - VSN of tape (" << vol1.getVSN() << ") is not the one requested (" << volId
           << ")";
    throw TapeFormatError(ex_str.str());
  }
}

void HeaderChecker::checkOSM(const osm::LABEL& osmLabel, const std::string& volId) {
  if (osmLabel.name().compare(volId) != 0) {
    std::stringstream ex_str;
    ex_str << "[OsmReadSession::OsmReadSession()] - VSN of tape (" << osmLabel.name() << ") is not the one requested ("
           << volId << ")";
    throw TapeFormatError(ex_str.str());
  }
}

void HeaderChecker::checkGnuTarVolume(const GnuTarHeader& header, const std::string& volId) {
  if (header.m_strName != volId) {
    std::ostringstream ex_str;
    ex_str << "[HeaderChecker::checkGnuTarVolume()] - VSN of tape (" << header.m_strName
           << ") is not the one requested (" << volId << ")";
    throw TapeFormatError(ex_str.str());
  }
}

bool HeaderChecker::checkHeaderNumericalField(const std::string& headerField,
                                              const uint64_t value,
                                              const HeaderBase& base) {
  uint64_t res = 0;
  std::stringstream field_converter;
  field_converter << headerField;
  switch (base) {
    case HeaderBase::octal:
      field_converter >> std::oct >> res;
      break;
    case HeaderBase::decimal:
      field_converter >> std::dec >> res;
      break;
    case HeaderBase::hexadecimal:
      field_converter >> std::hex >> res;
      break;
    default:
      throw cta::exception::InvalidArgument("Unrecognised base in HeaderChecker::checkHeaderNumericalField");
  }
  return value == res;
}

void HeaderChecker::checkHDR1(const HDR1& hdr1, const RetrieveJob& filetoRecall, const daemon::VolumeInfo& volInfo) {
  const std::string& volId = volInfo.vid;
  if (!checkHeaderNumericalField(hdr1.getFileId(),
                                 filetoRecall.retrieveRequest.archiveFileID,
                                 HeaderBase::hexadecimal)) {
    // the nsfileid stored in HDR1 as an hexadecimal string . The one in
    // filetoRecall is numeric
    std::ostringstream ex_str;
    ex_str << "[HeaderChecker::checkHDR1] - Invalid fileid detected: (0x)\"" << hdr1.getFileId() << "\". Wanted: 0x"
           << std::hex << filetoRecall.retrieveRequest.archiveFileID << std::endl;
    throw TapeFormatError(ex_str.str());
  }

  // the following should never ever happen... but never say never...
  if (hdr1.getVSN().compare(volId)) {
    std::ostringstream ex_str;
    ex_str << "[HeaderChecker::checkHDR1] - Wrong volume ID info found in hdr1: " << hdr1.getVSN()
           << ". Wanted: " << volId;
    throw TapeFormatError(ex_str.str());
  }
}

void HeaderChecker::checkUHL1(const UHL1& uhl1, const cta::RetrieveJob& fileToRecall) {
  if (!checkHeaderNumericalField(uhl1.getfSeq(), fileToRecall.selectedTapeFile().fSeq, HeaderBase::decimal)) {
    std::ostringstream ex_str;
    ex_str << "[HeaderChecker::checkUHL1] - Invalid fseq detected in uhl1: \"" << uhl1.getfSeq()
           << "\". Wanted: " << fileToRecall.selectedTapeFile().fSeq;
    throw TapeFormatError(ex_str.str());
  }
}

void HeaderChecker::checkUTL1(const UTL1& utl1, const uint32_t fSeq) {
  if (!checkHeaderNumericalField(utl1.getfSeq(), static_cast<uint64_t>(fSeq), HeaderBase::decimal)) {
    std::ostringstream ex_str;
    ex_str << "[HeaderChecker::checkUTL1] - Invalid fseq detected in utl1: \"" << utl1.getfSeq()
           << "\". Wanted: " << fSeq;
    throw TapeFormatError(ex_str.str());
  }
}

std::optional<std::string> HeaderChecker::checkVolumeLabel(drive::DriveInterface& drive, LabelFormat labelFormat) {
  std::optional<std::string> volumeLabelVSN;
  auto vol1Label = [](drive::DriveInterface& drive, const std::string& expectedLblStandard) {
    tapeFile::VOL1 vol1;
    drive.readExactBlock(reinterpret_cast<void*>(&vol1),
                         sizeof(vol1),
                         "[HeaderChecker::checkVolumeLabel()] - Reading header VOL1");
    vol1.verify(expectedLblStandard.c_str());
    return vol1.getVSN();
  };

  auto osmLabel = [](drive::DriveInterface& drive) {
    tapeFile::osm::LABEL osmLabel;
    drive.readExactBlock(reinterpret_cast<void*>(osmLabel.rawLabel()),
                         tapeFile::osm::LIMITS::MAXMRECSIZE,
                         "[HeaderChecker::checkVolumeLabel()] - Reading OSM label - part 1");
    drive.readExactBlock(reinterpret_cast<void*>(osmLabel.rawLabel() + tapeFile::osm::LIMITS::MAXMRECSIZE),
                         tapeFile::osm::LIMITS::MAXMRECSIZE,
                         "[HeaderChecker::checkVolumeLabel()] - Reading OSM label - part 2");
    osmLabel.decode();
    return osmLabel.name();
  };

  auto enstoreLabel = [](drive::DriveInterface& drive) {
    tapeFile::VOL1 vol1;

    size_t blockSize = 256 * 1024;
    auto data = std::make_unique<char[]>(blockSize + 1);
    if (size_t bytes_read = drive.readBlock(data.get(), blockSize); bytes_read < sizeof(vol1)) {
      throw cta::exception::Exception("Too few bytes read from label");
    }
    memcpy(&vol1, data.get(), sizeof(vol1));

    // Enstore tapes are normally "0" and EnstoreLarge tapes are normally "3"
    // But if tapes are recycled from one format to the other, it could be flipped
    try {
      vol1.verify("0");
    } catch (std::exception&) {
      try {
        vol1.verify("3");
      } catch (std::exception& e) {
        throw TapeFormatError(e.what());
      };
    };

    return vol1.getVSN();
  };

  // GNU tar has no mandatory volume label. If the archive was created with "tar -V <label>", the first header is a
  // GNU volume header carrying the label; otherwise no label is returned (std::nullopt).
  auto gnuTarLabel = [](drive::DriveInterface& drive) -> std::optional<std::string> {
    std::vector<uint8_t> data(GnuTarHeader::MAX_TAPE_BLOCK_SIZE);
    const auto bytesRead = drive.readBlock(data.data(), data.size());
    if (bytesRead < static_cast<ssize_t>(GnuTarHeader::BLOCKSIZE)) {
      throw cta::exception::Exception("Too few bytes read from GNU tar header");
    }
    GnuTarHeader header;
    if (header.decode(data.data(), static_cast<size_t>(bytesRead)) == 0) {
      throw TapeFormatError("GNU tar tape starts with an empty archive");
    }
    if (!header.isVolume()) {
      return std::nullopt;
    }
    return header.m_strName;
  };

  try {
    switch (labelFormat) {
      case LabelFormat::CTA:
        volumeLabelVSN = vol1Label(drive, "3");
        break;
      case LabelFormat::OSM:
        volumeLabelVSN = osmLabel(drive);
        break;
      case LabelFormat::Enstore:  // Same conditions for Enstore and EnstoreLarge
      case LabelFormat::EnstoreLarge:
        volumeLabelVSN = enstoreLabel(drive);
        break;
      case LabelFormat::GNUTar:
        volumeLabelVSN = gnuTarLabel(drive);
        break;
      default: {
        cta::exception::Exception ex;
        ex.getMessage() << "In HeaderChecker::checkVolumeLabel(): unknown label format: ";
        ex.getMessage() << std::showbase << std::internal << std::setfill('0') << std::hex << std::setw(4)
                        << static_cast<unsigned int>(labelFormat);
        throw ex;
      }
    }
  } catch (cta::exception::Exception& ne) {
    std::ostringstream ex_str;
    ex_str << "Failed to check volume label: " << ne.getMessageValue();
    throw TapeFormatError(ex_str.str());
  }

  return volumeLabelVSN;
}

}  // namespace cta::tape::tapeFile
