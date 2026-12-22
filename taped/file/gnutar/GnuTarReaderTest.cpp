/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

/*
 * Reads a tape written with GNU tar on a real (or mhvtl) drive through the CTA GNUTar read path.
 *
 * Usage: cta-test-gnutar-reader <drive name> <nst device> [VID|-] [fSeq|-] [output directory|-] [block ID]
 *
 * fSeq "-" means unknown and requires a block ID.
 *
 * With a block ID (the global SCSI logical object ID of the archive's first record, as printed by "mt tell" with
 * the tape positioned at the start of the archive), the file is recalled by block ID like cta-taped does when
 * the catalogue holds one; without it, by fSeq. Either way, the block IDs found on tape are printed so recorded
 * IDs can be checked before importing them into the catalogue.
 *
 * With an output directory, the recalled file is written to <output directory>/<name stored in the tar header>
 * (sub-directories in the tar name are recreated; existing files are never overwritten), and its size and
 * adler32 checksum are printed so the data can be compared with the original (cmp, md5sum, xrdadler32).
 * Use "-" as VID to keep the default.
 *
 * Example tape preparation:
 *   mt -f /dev/nst0 rewind
 *   tar -b 8192 -V MYVID1 -cf /dev/nst0 file1   # fSeq 1 (the -V volume header is optional)
 *   tar -b 8192 -cf /dev/nst0 file2             # fSeq 2
 *
 * Any blocking factor works: the record size is detected from the tape (max 8 MiB, i.e. -b 16384).
 *
 * If the first archive has a GNU volume header (tar -V), its label is used as the VID; otherwise the VID
 * argument is used (default "GNUTAR").
 *
 * Works on mhVTL and on real drives. The drive product (which selects the CTA drive driver) is read from sysfs
 * like cta-taped does; CTA_TEST_DRIVE_PRODUCT can override it (e.g. CTA_TEST_DRIVE_PRODUCT=T10000D).
 */

#include "common/dataStructures/LabelFormat.hpp"
#include "scheduler/RetrieveJob.hpp"
#include "taped/drive/DriveFactory.hpp"
#include "taped/drive/DriveInterface.hpp"
#include "taped/file/Exceptions.hpp"
#include "taped/file/FileReader.hpp"
#include "taped/file/FileReaderFactory.hpp"
#include "taped/file/HeaderChecker.hpp"
#include "taped/file/ReadSession.hpp"
#include "taped/file/ReadSessionFactory.hpp"
#include "taped/file/gnutar/GnuTarFileHeaderStructure.hpp"
#include "taped/scsi/Device.hpp"
#include "taped/session/VolumeInfo.hpp"
#include "taped/system/Wrapper.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

namespace {
std::string g_device_name;
std::string g_device_path;
std::string g_vid = "GNUTAR";
uint64_t g_fSeq = 1;
bool g_fSeqKnown = true;
std::string g_outputDir;
std::optional<uint64_t> g_blockId;

using cta::tape::tapeFile::GnuTarHeader;

std::string fSeqString(uint64_t fSeq) {
  return g_fSeqKnown ? std::to_string(fSeq) : std::string("unknown");
}

double secondsSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
}

/**
 * Streaming adler32 (same checksum CTA/EOS store), implemented here to keep this tool free of extra link deps.
 */
class Adler32 {
public:
  void update(const char* data, size_t len) {
    constexpr uint32_t MOD_ADLER = 65521;
    for (size_t i = 0; i < len; ++i) {
      m_a = (m_a + static_cast<uint8_t>(data[i])) % MOD_ADLER;
      m_b = (m_b + m_a) % MOD_ADLER;
    }
  }

  std::string hex() const {
    std::ostringstream oss;
    oss << std::hex << std::setw(8) << std::setfill('0') << ((m_b << 16) | m_a);
    return oss.str();
  }

private:
  uint32_t m_a = 1;
  uint32_t m_b = 0;
};

/**
 * Accumulates tape records of one tape file so that tar headers can be decoded across record boundaries.
 * Used only by this tool to discover the member name; the data itself is read by the production reader.
 */
class TarRecordBuffer {
public:
  explicit TarRecordBuffer(cta::tape::drive::DriveInterface& drive) : m_drive(drive) {}

  // Make sure bytes [offset, offset + count) are buffered
  void ensure(size_t offset, size_t count) {
    std::vector<uint8_t> record(GnuTarHeader::MAX_TAPE_BLOCK_SIZE);
    while (m_data.size() < offset + count) {
      const auto bytesRead = m_drive.readBlock(record.data(), record.size());
      if (bytesRead <= 0) {
        throw cta::exception::Exception("Unexpected file mark while reading tar headers");
      }
      m_data.insert(m_data.end(), record.begin(), record.begin() + bytesRead);
    }
  }

  const uint8_t* at(size_t offset) const { return m_data.data() + offset; }

private:
  cta::tape::drive::DriveInterface& m_drive;
  std::vector<uint8_t> m_data;
};

std::string cString(const uint8_t* field, size_t maxLen) {
  const auto* begin = reinterpret_cast<const char*>(field);
  return {begin, strnlen(begin, maxLen)};
}

/**
 * Extract "path=" from PAX extended header records ("<len> <key>=<value>\n").
 */
std::string paxPath(const std::string& records) {
  size_t pos = 0;
  while (pos < records.size()) {
    const auto space = records.find(' ', pos);
    if (space == std::string::npos) {
      break;
    }
    const auto len = std::strtoull(records.c_str() + pos, nullptr, 10);
    if (len == 0 || pos + len > records.size() || space + 1 >= pos + len) {
      break;
    }
    const std::string record = records.substr(space + 1, pos + len - space - 2);  // drop trailing '\n'
    if (record.rfind("path=", 0) == 0) {
      return record.substr(5);
    }
    pos += len;
  }
  return {};
}

struct TarMemberInfo {
  std::string name;
  uint64_t size = 0;
};

/**
 * Decode the headers at the start of the current tape file up to the first regular file, resolving GNU long
 * names ('L'), PAX paths ('x') and POSIX ustar prefixes. Leaves the drive somewhere inside the tape file.
 */
TarMemberInfo peekFirstRegularMember(cta::tape::drive::DriveInterface& drive) {
  constexpr size_t BLOCK = GnuTarHeader::BLOCKSIZE;
  constexpr uint64_t MAX_META_SIZE = 1024 * 1024;  // bound for long-name/PAX data, protects against corruption
  constexpr size_t PREFIX_OFFSET = 345;
  constexpr size_t PREFIX_SIZE = 155;

  TarRecordBuffer buffer(drive);
  size_t offset = 0;
  std::string overrideName;

  while (true) {
    buffer.ensure(offset, BLOCK);
    GnuTarHeader header;
    if (header.decode(buffer.at(offset), BLOCK) == 0) {
      throw cta::exception::Exception("End of tar archive reached before finding a regular file");
    }
    const uint8_t* raw = buffer.at(offset);
    offset += BLOCK;
    const auto dataSize = header.m_ui64FileSize;

    if (header.isRegularFile()) {
      TarMemberInfo info;
      info.size = dataSize;
      if (!overrideName.empty()) {
        info.name = overrideName;
      } else {
        info.name = header.m_strName;
        // POSIX ustar ("ustar\0"): long paths are split into prefix + name
        if (std::memcmp(raw + GnuTarHeader::MAGIC_OFFSET, "ustar\0", 6) == 0) {
          const auto prefix = cString(raw + PREFIX_OFFSET, PREFIX_SIZE);
          if (!prefix.empty()) {
            info.name = prefix + "/" + info.name;
          }
        }
      }
      return info;
    }

    if ((header.m_cTypeFlag == GnuTarHeader::TYPE_GNU_LONGNAME || header.m_cTypeFlag == GnuTarHeader::TYPE_PAX_EXTENDED)
        && dataSize <= MAX_META_SIZE) {
      buffer.ensure(offset, static_cast<size_t>(dataSize));
      const std::string content(reinterpret_cast<const char*>(buffer.at(offset)), static_cast<size_t>(dataSize));
      if (header.m_cTypeFlag == GnuTarHeader::TYPE_GNU_LONGNAME) {
        overrideName = cString(buffer.at(offset), static_cast<size_t>(dataSize));
      } else if (auto path = paxPath(content); !path.empty()) {
        overrideName = path;
      }
    } else if (header.m_cTypeFlag != GnuTarHeader::TYPE_GNU_LONGLINK) {
      overrideName.clear();  // a long name applies only to the member right after it
    }
    offset += static_cast<size_t>(GnuTarHeader::paddedSize(dataSize));
  }
}

/**
 * Build <outputDir>/<tar name>, refusing absolute paths and ".." so nothing is written outside outputDir.
 */
std::filesystem::path safeOutputPath(const std::string& outputDir, const std::string& tarName) {
  std::filesystem::path relative;
  for (const auto& part : std::filesystem::path(tarName).relative_path()) {
    const auto s = part.string();
    if (s.empty() || s == ".") {
      continue;
    }
    if (s == "..") {
      throw cta::exception::Exception("Refusing tar member name containing '..': " + tarName);
    }
    relative /= part;
  }
  if (relative.empty()) {
    throw cta::exception::Exception("Tar member has an empty name");
  }
  return std::filesystem::path(outputDir) / relative;
}
}  // namespace

class GnuTarRetrieveJob : public cta::RetrieveJob {
public:
  GnuTarRetrieveJob()
      : cta::RetrieveJob(nullptr,
                         cta::common::dataStructures::RetrieveRequest(),
                         cta::common::dataStructures::ArchiveFile(),
                         1,
                         cta::PositioningMethod::ByFSeq) {}
};

class GnuTarReaderTest : public ::testing::Test {
protected:
  GnuTarReaderTest() : m_sWrapper(), m_dev() {}

  void SetUp() override {
    m_nstDev = g_device_path;
    m_devName = g_device_name;
  }

  void createDrive() {
    // The product string selects the CTA drive driver (LTO, T10000, 3592...). It is read from sysfs like cta-taped
    // does; CTA_TEST_DRIVE_PRODUCT overrides it. mhVTL drives are detected by serial number.
    std::string productSource;
    try {
      cta::tape::SCSI::DeviceVector devices(m_sWrapper);
      m_dev = devices.findBySymlink(m_nstDev);
      productSource = "from sysfs";
    } catch (cta::exception::Exception& ex) {
      std::cout << "WARNING: could not find " << m_nstDev << " in sysfs (" << ex.getMessageValue()
                << "); assuming an IBM LTO drive" << std::endl;
      m_dev.product = "ULT3580-TD8";
      productSource = "default";
    }
    if (const char* productOverride = std::getenv("CTA_TEST_DRIVE_PRODUCT"); productOverride && *productOverride) {
      m_dev.product = productOverride;
      productSource = "from CTA_TEST_DRIVE_PRODUCT";
    }
    m_dev.nst_dev = m_nstDev;
    std::cout << "Drive product used to select the CTA driver: \"" << m_dev.product << "\" (" << productSource << ")"
              << std::endl;
    m_drive = cta::tape::drive::createDrive(m_dev, m_sWrapper);

    // Report the drive identity. Unlike the Enstore/OSM readers, this is informational only so that the tool can
    // also be used on real drives, not just on the mhVTL CI drive.
    try {
      cta::tape::drive::deviceInfo devInfo = m_drive->getDeviceInfo();
      auto removeWhiteSpaces = [](std::string str) {
        str.erase(std::remove_if(str.begin(), str.end(), [](uint8_t x) { return std::isspace(x); }), str.end());
        return str;
      };
      const auto vendor = removeWhiteSpaces(devInfo.vendor);
      const auto product = removeWhiteSpaces(devInfo.product);
      const auto serialNumber = removeWhiteSpaces(devInfo.serialNumber);
      std::cout << "Drive " << m_devName << " (" << m_nstDev << "): vendor=" << vendor << " product=" << product
                << " revision=" << devInfo.productRevisionLevel << " serial=" << serialNumber << std::endl;
      if (serialNumber.find("MHVTL") == std::string::npos) {
        std::cout << "NOTE: not an mhVTL drive; reading a real tape" << std::endl;
      }
    } catch (cta::exception::Exception& ex) {
      FAIL() << "Could not query the drive. " << ex.getMessageValue();
    }

    auto stepStart = std::chrono::steady_clock::now();
    try {
      m_drive->waitUntilTapeLoaded(std::chrono::seconds(5), /*retryWhenAbsent=*/true);
    } catch (cta::exception::Exception& ex) {
      FAIL() << "The drive is not ready to use. " << ex.getMessageValue();
    }
    std::cout << "[setup] drive ready: " << secondsSince(stepStart) << " s" << std::endl;

    // If a previous run left the tape far from BOT, this rewind travels all the way back
    stepStart = std::chrono::steady_clock::now();
    m_drive->rewind();
    std::cout << "[setup] initial rewind: " << secondsSince(stepStart) << " s" << std::endl;
  }

  std::string readTapeVid(const cta::common::dataStructures::Label::Format labelFormat) {
    const auto stepStart = std::chrono::steady_clock::now();
    m_drive->rewind();
    m_drive->waitUntilTapeLoaded(std::chrono::seconds(5), /*retryWhenAbsent=*/true);
    // Returns the tar -V volume label, or an empty string when the archive has none (same check as cta-taped's
    // drive cleaner: rewind + read of the first record)
    auto label = cta::tape::tapeFile::HeaderChecker::checkVolumeLabel(*m_drive, labelFormat);
    std::cout << "[setup] volume label check (rewind + read first record): " << secondsSince(stepStart) << " s"
              << std::endl;
    return label.value_or("");
  }

  cta::tape::System::realWrapper m_sWrapper;
  cta::tape::SCSI::DeviceInfo m_dev;
  std::unique_ptr<cta::tape::drive::DriveInterface> m_drive;
  std::string m_nstDev;
  std::string m_devName;
};

TEST_F(GnuTarReaderTest, ReadGnuTarTape) {
  createDrive();

  using LabelFormat = cta::common::dataStructures::Label::Format;
  const auto labelFormat = LabelFormat::GNUTar;
  const auto labelVid = readTapeVid(labelFormat);
  const auto vid = labelVid.empty() ? g_vid : labelVid;
  std::cout << "Tape VID: " << vid << (labelVid.empty() ? " (no tar volume header)" : " (from tar volume header)")
            << ", reading fSeq " << fSeqString(g_fSeq) << std::endl;

  cta::tape::daemon::VolumeInfo volInfo;
  volInfo.vid = vid;
  volInfo.nbFiles = 1;
  volInfo.labelFormat = labelFormat;
  volInfo.mountType = cta::common::dataStructures::MountType::Retrieve;

  // Same rule as the production reader: block ID 0 is only meaningful for fSeq 1, otherwise it falls back to fSeq.
  // With an unknown fSeq (internally 1) the block ID is always used.
  const bool byBlockId = g_blockId.has_value() && !(*g_blockId == 0 && g_fSeq != 1);
  if (g_blockId && !byBlockId) {
    std::cout << "NOTE: block ID 0 for fSeq " << g_fSeq << " means \"no block ID\": positioning by fSeq" << std::endl;
  }

  // Open the read session first, like a mount: the tape is still near BOT so its rewinds are cheap.
  // This runs the same per-mount checks as cta-taped: blank tape check (rewind, space 1 record, rewind) and the
  // GNU tar session check (rewind, disable LBP, read first record, rewind).
  const auto sessionStart = std::chrono::steady_clock::now();
  auto readSession = cta::tape::tapeFile::ReadSessionFactory::create(*m_drive, volInfo, false);
  std::cout << "[setup] read session opened (per-mount checks): " << secondsSince(sessionStart) << " s" << std::endl;

  // Discover the member name/size directly from the tar headers (tool-only; production code does not need it).
  // This is the only long tape movement: from BOT to the archive, as for the first recall of a mount.
  const auto positioningStart = std::chrono::steady_clock::now();
  if (byBlockId) {
    m_drive->positionToLogicalObject(static_cast<uint32_t>(*g_blockId));
  } else if (g_fSeq > 1) {
    m_drive->spaceFileMarksForward(static_cast<size_t>(g_fSeq - 1));
  }
  const auto archiveStartBlockId = m_drive->getPositionInfo().currentPosition;
  std::cout << "Archive start block ID (reported by drive): " << archiveStartBlockId << ", reached from BOT in "
            << secondsSince(positioningStart) << " s" << std::endl;
  TarMemberInfo member;
  try {
    member = peekFirstRegularMember(*m_drive);
  } catch (cta::exception::Exception& ex) {
    FAIL() << "Could not decode tar headers at fSeq " << fSeqString(g_fSeq) << (byBlockId ? " / block ID " : "")
           << (byBlockId ? std::to_string(*g_blockId) : "") << ": " << ex.getMessageValue();
  }
  std::cout << "Tar member: \"" << member.name << "\", size " << member.size << " bytes" << std::endl;

  std::ofstream output;
  std::filesystem::path outputPath;
  if (!g_outputDir.empty()) {
    try {
      outputPath = safeOutputPath(g_outputDir, member.name);
    } catch (cta::exception::Exception& ex) {
      FAIL() << ex.getMessageValue();
    }
    ASSERT_FALSE(std::filesystem::exists(outputPath)) << "Output file already exists, not overwriting: " << outputPath;
    std::filesystem::create_directories(outputPath.parent_path());
    output.open(outputPath, std::ios::binary);
    ASSERT_TRUE(output.is_open()) << "Cannot open output file " << outputPath;
  }

  // Hand the tape over to the production reader, which is now only a few records past the archive start.
  // The session state is set as cta-taped would have it at this point of a mount.
  readSession->setCurrentFseq(static_cast<uint32_t>(g_fSeq));
  if (byBlockId) {
    // Block ID mode: the reader does its own LOCATE to the block ID (a short move back)
    readSession->invalidateCurrentBlockId();
  } else {
    // fSeq mode: the reader cannot space file marks back to the start of the archive it is in, so go back to the
    // start ourselves; the reader then finds the tape in place for this fSeq
    m_drive->positionToLogicalObject(archiveStartBlockId);
    readSession->setCurrentBlockId(archiveStartBlockId);
  }

  GnuTarRetrieveJob fileToRecall;
  fileToRecall.selectedCopyNb = 0;
  fileToRecall.archiveFile.tapeFiles.push_back(cta::common::dataStructures::TapeFile());
  fileToRecall.archiveFile.fileSize = member.size;  // what the catalogue would hold for this file
  fileToRecall.selectedTapeFile().fSeq = g_fSeq;
  fileToRecall.selectedTapeFile().blockId = g_blockId.value_or(0);
  fileToRecall.retrieveRequest.archiveFileID = 1;
  fileToRecall.positioningMethod = g_blockId ? cta::PositioningMethod::ByBlock : cta::PositioningMethod::ByFSeq;
  std::cout << "Positioning: "
            << (byBlockId ? "by block ID " + std::to_string(*g_blockId) : "by fSeq " + fSeqString(g_fSeq))
            << std::endl;

  const auto readerPositioningStart = std::chrono::steady_clock::now();
  auto reader = cta::tape::tapeFile::FileReaderFactory::create(*readSession, fileToRecall);
  std::cout << "Reader positioned and tar headers checked in " << secondsSince(readerPositioningStart) << " s"
            << std::endl;
  const auto readStart = std::chrono::steady_clock::now();
  const size_t blockSize = reader->getBlockSize();
  std::vector<char> data(blockSize);
  size_t blocksRead = 0;
  uint64_t bytesRead = 0;
  Adler32 adler32;

  try {
    while (true) {
      const auto n = reader->readNextDataBlock(data.data(), blockSize);
      adler32.update(data.data(), n);
      if (output.is_open()) {
        output.write(data.data(), static_cast<std::streamsize>(n));
        ASSERT_TRUE(output.good()) << "Write error on " << outputPath;
      }
      bytesRead += n;
      ++blocksRead;
    }
  } catch (const cta::tape::tapeFile::EndOfFile&) {}

  const auto readSeconds = secondsSince(readStart);
  std::cout << "Tar record size: " << blockSize << " bytes, read " << bytesRead << " payload bytes in " << blocksRead
            << " blocks, " << readSeconds << " s";
  if (readSeconds > 0) {
    std::cout << " (" << static_cast<double>(bytesRead) / readSeconds / 1e6 << " MB/s)";
  }
  std::cout << std::endl;
  std::cout << "adler32: " << adler32.hex() << std::endl;
  if (output.is_open()) {
    output.close();
    ASSERT_FALSE(output.fail()) << "Error closing " << outputPath;
    std::cout << "Written to: " << outputPath.string() << std::endl;
  }
  ASSERT_EQ(bytesRead, member.size) << "Bytes read differ from the size in the tar header";
  // After EndOfFile the reader must have consumed the file mark and be ready for the next archive
  ASSERT_EQ(readSession->getCurrentFseq(), g_fSeq + 1);
  ASSERT_EQ(readSession->getCurrentFilePart(), cta::tape::tapeFile::PartOfFile::Header);

  // The drive is now just past this archive's file mark, i.e. at the start of the next archive
  const auto nextBlockId = m_drive->getPositionInfo().currentPosition;
  std::cout << "This archive: block IDs " << archiveStartBlockId << " - " << (nextBlockId - 1)
            << " (last one is the file mark); next archive";
  if (g_fSeqKnown) {
    std::cout << " (fSeq " << g_fSeq + 1 << ")";
  }
  std::cout << " starts at block ID " << nextBlockId << std::endl;
  if (const auto tracked = readSession->getCurrentBlockId(); tracked) {
    // The reader's own bookkeeping (used to skip locates for in-order recalls) must agree with the drive
    ASSERT_EQ(*tracked, nextBlockId) << "Reader block ID tracking disagrees with the drive position";
  }
}

namespace {
void printUsage(std::ostream& os, const char* program) {
  os << "Usage: " << program << " <drive name> <nst device> [VID|-] [fSeq|-] [output directory|-] [block ID]\n"
     << "\n"
     << "Reads one file from a GNU tar tape through the cta-taped GNUTar read path and checks it.\n"
     << "\n"
     << "Arguments:\n"
     << "  drive name        Drive name, as in the cta-taped configuration (informational)\n"
     << "  nst device        Non-rewinding tape device, e.g. /dev/nst0\n"
     << "  VID               Tape VID, used when the tape has no 'tar -V' volume label.\n"
     << "                    '-' = default (GNUTAR). A 'tar -V' label on the tape takes precedence.\n"
     << "  fSeq              Tape file (tar archive) number, 1 = first archive on the tape. Default: 1.\n"
     << "                    '-' = unknown; then a block ID is required.\n"
     << "  output directory  Write the recalled file to <dir>/<name stored in the tar header>.\n"
     << "                    Sub-directories are created; existing files are never overwritten.\n"
     << "                    '-' or omitted = read and check only, write nothing.\n"
     << "  block ID          Position by block ID (SCSI logical object ID of the archive's first record,\n"
     << "                    as printed by 'mt tell' at the start of the archive), like cta-taped does\n"
     << "                    when the catalogue holds one. Omitted = position by fSeq (count file marks).\n"
     << "                    Block ID 0 with an fSeq other than 1 means 'no block ID' and falls back to fSeq.\n"
     << "\n"
     << "Environment:\n"
     << "  CTA_TEST_DRIVE_PRODUCT  Override the drive product used to select the CTA drive driver. By default\n"
     << "                          it is read from sysfs like cta-taped does (falls back to ULT3580-TD8, IBM\n"
     << "                          LTO, if the device is not found). Example: T10000D.\n"
     << "                          With sudo, pass it after sudo: sudo CTA_TEST_DRIVE_PRODUCT=... " << program
     << " ...\n"
     << "\n"
     << "Output: drive identity, timings of each step, tar member name and size, block IDs of the archive\n"
     << "and of the next one, record size, throughput and the adler32 checksum of the data.\n"
     << "The test fails if the data read does not match the size in the tar header.\n"
     << "\n"
     << "Examples:\n"
     << "  # first archive, check only\n"
     << "  " << program << " drive0 /dev/nst0\n"
     << "  # third archive by fSeq, written to /data/verify\n"
     << "  " << program << " drive0 /dev/nst0 - 3 /data/verify\n"
     << "  # by block ID, fSeq unknown\n"
     << "  " << program << " drive0 /dev/nst0 - - /data/verify 123456\n"
     << "\n"
     << "GoogleTest options (e.g. --gtest_output=xml:report.xml) are accepted as well.\n";
}
}  // namespace

int main(int argc, char** argv) {
  // Handle -h/--help ourselves: GoogleTest would otherwise print its own help
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "-h" || arg == "--help") {
      printUsage(std::cout, argv[0]);
      return EXIT_SUCCESS;
    }
  }
  if (argc < 2) {
    printUsage(std::cout, argv[0]);
    return EXIT_FAILURE;
  }

  ::testing::InitGoogleTest(&argc, argv);  // Removes the gtest flags, leaving our positional arguments
  if (argc < 3) {
    std::cerr << "Missing arguments: a drive name and an nst device are required.\n\n";
    printUsage(std::cerr, argv[0]);
    return EXIT_FAILURE;
  }
  g_device_name = argv[1];
  g_device_path = argv[2];
  if (argc > 3 && std::string(argv[3]) != "-" && argv[3][0] != '\0') {
    g_vid = argv[3];
  }
  if (argc > 4) {
    if (std::string(argv[4]) == "-") {
      // Unknown fSeq: only possible when recalling by block ID. Internally fSeq 1 is used, for which any block ID
      // (including 0, the start of the first archive) is honoured by the reader.
      g_fSeqKnown = false;
      g_fSeq = 1;
    } else {
      char* end = nullptr;
      g_fSeq = std::strtoull(argv[4], &end, 10);
      if (end == argv[4] || *end != '\0' || g_fSeq < 1) {
        std::cerr << "fSeq must be a number >= 1, or \"-\" together with a block ID" << std::endl;
        return EXIT_FAILURE;
      }
    }
  }
  if (argc > 5 && std::string(argv[5]) != "-") {
    g_outputDir = argv[5];
  }
  if (argc > 6) {
    char* end = nullptr;
    const auto blockId = std::strtoull(argv[6], &end, 10);
    if (end == argv[6] || *end != '\0' || blockId > std::numeric_limits<uint32_t>::max()) {
      std::cerr << "Invalid block ID: " << argv[6] << std::endl;
      return EXIT_FAILURE;
    }
    g_blockId = blockId;
  }
  if (!g_fSeqKnown && !g_blockId) {
    std::cerr << "fSeq \"-\" requires a block ID (6th argument)" << std::endl;
    return EXIT_FAILURE;
  }
  return RUN_ALL_TESTS();
}
