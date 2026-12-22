/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/dataStructures/LabelFormat.hpp"
#include "scheduler/RetrieveJob.hpp"
#include "taped/drive/FakeDrive.hpp"
#include "taped/file/Exceptions.hpp"
#include "taped/file/FileReader.hpp"
#include "taped/file/FileReaderFactory.hpp"
#include "taped/file/ReadSession.hpp"
#include "taped/file/ReadSessionFactory.hpp"
#include "taped/file/gnutar/GnuTarFileHeaderStructure.hpp"
#include "taped/session/VolumeInfo.hpp"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>

namespace unitTests {
namespace {

using cta::tape::tapeFile::GnuTarHeader;

// Default GNU tar blocking factor (-b 20)
constexpr size_t TAR_RECORD_SIZE = 20 * GnuTarHeader::BLOCKSIZE;

class GnuTarTestingRetrieveJob : public cta::RetrieveJob {
public:
  GnuTarTestingRetrieveJob(uint64_t fSeq,
                           uint64_t fileSize,
                           cta::PositioningMethod method = cta::PositioningMethod::ByFSeq,
                           uint64_t blockId = 0)
      : cta::RetrieveJob(nullptr,
                         cta::common::dataStructures::RetrieveRequest(),
                         cta::common::dataStructures::ArchiveFile(),
                         1,
                         method) {
    selectedCopyNb = 0;
    archiveFile.tapeFiles.emplace_back();
    archiveFile.fileSize = fileSize;
    selectedTapeFile().fSeq = fSeq;
    selectedTapeFile().blockId = blockId;
    retrieveRequest.archiveFileID = fSeq;
  }
};

// Write `digits` zero-padded octal digits at dst
void writeOctal(uint8_t* dst, size_t digits, uint64_t value) {
  for (size_t i = digits; i > 0; --i) {
    dst[i - 1] = static_cast<uint8_t>('0' + (value & 7));
    value >>= 3;
  }
}

// Checksum is computed with the checksum field filled with spaces, then written as 6 octal digits, NUL, space
void updateChecksum(std::vector<uint8_t>& block) {
  std::memset(block.data() + GnuTarHeader::CHKSUM_OFFSET, ' ', 8);
  uint64_t sum = 0;
  for (size_t i = 0; i < GnuTarHeader::BLOCKSIZE; ++i) {
    sum += block[i];
  }
  writeOctal(block.data() + GnuTarHeader::CHKSUM_OFFSET, 6, sum);
  block[GnuTarHeader::CHKSUM_OFFSET + 6] = '\0';
  block[GnuTarHeader::CHKSUM_OFFSET + 7] = ' ';
}

std::vector<uint8_t> makeTarHeader(const std::string& name, uint64_t size, char typeflag) {
  std::vector<uint8_t> block(GnuTarHeader::BLOCKSIZE, 0);
  std::memcpy(block.data(), name.data(), std::min<size_t>(name.size(), 100));
  // Numeric fields: n-1 octal digits followed by a NUL, as written by GNU tar
  writeOctal(block.data() + 100, 7, 0644);                       // mode
  writeOctal(block.data() + 108, 7, 0);                          // uid
  writeOctal(block.data() + 116, 7, 0);                          // gid
  writeOctal(block.data() + GnuTarHeader::SIZE_OFFSET, 11, size);  // size
  writeOctal(block.data() + 136, 11, 0);                         // mtime
  block[GnuTarHeader::TYPEFLAG_OFFSET] = static_cast<uint8_t>(typeflag);
  std::memcpy(block.data() + GnuTarHeader::MAGIC_OFFSET, "ustar  ", 8);  // GNU magic + version
  updateChecksum(block);
  return block;
}

void appendMember(std::vector<uint8_t>& archive, const std::string& name, const std::string& content, char typeflag) {
  const auto header = makeTarHeader(name, content.size(), typeflag);
  archive.insert(archive.end(), header.begin(), header.end());
  archive.insert(archive.end(), content.begin(), content.end());
  archive.resize(archive.size() + (GnuTarHeader::paddedSize(content.size()) - content.size()), 0);
}

/**
 * Write one tar archive as one tape file: members, two zero blocks, padded to full records, then a file mark.
 * @return the block ID (logical object ID) of the first record of the archive, as "mt tell" would report it
 */
uint32_t writeTarTapeFile(cta::tape::drive::FakeDrive& drive, std::vector<uint8_t> archive, size_t recordSize) {
  const auto startBlockId = drive.getPositionInfo().currentPosition;
  archive.resize(archive.size() + 2 * GnuTarHeader::BLOCKSIZE, 0);
  archive.resize((archive.size() + recordSize - 1) / recordSize * recordSize, 0);
  for (size_t offset = 0; offset < archive.size(); offset += recordSize) {
    drive.writeBlock(archive.data() + offset, recordSize);
  }
  drive.writeSyncFileMarks(1);
  return startBlockId;
}

std::vector<uint8_t> simpleArchive(const std::string& name, const std::string& payload) {
  std::vector<uint8_t> archive;
  appendMember(archive, name, payload, GnuTarHeader::TYPE_REGULAR);
  return archive;
}

}  // namespace

class GnuTarTapeFileTest : public ::testing::Test {
protected:
  std::unique_ptr<cta::tape::tapeFile::ReadSession> makeSession() {
    m_drive.rewind();
    cta::tape::daemon::VolumeInfo volInfo;
    volInfo.vid = "GT0001";
    volInfo.nbFiles = 1;
    volInfo.labelFormat = cta::common::dataStructures::Label::Format::GNUTar;
    volInfo.mountType = cta::common::dataStructures::MountType::Retrieve;
    return cta::tape::tapeFile::ReadSessionFactory::create(m_drive, volInfo, false);
  }

  // Recall by fSeq; the catalogue file size is taken from the expected payload
  static std::string readFile(cta::tape::tapeFile::ReadSession& session,
                              uint64_t fSeq,
                              size_t expectedBlockSize,
                              const std::string& expectedPayload) {
    GnuTarTestingRetrieveJob fileToRecall(fSeq, expectedPayload.size());
    return readJob(session, fileToRecall, expectedBlockSize);
  }

  // Recall like cta-taped does: positioning by block ID
  static std::string readFileByBlockId(cta::tape::tapeFile::ReadSession& session,
                                       uint64_t fSeq,
                                       uint64_t blockId,
                                       size_t expectedBlockSize,
                                       const std::string& expectedPayload) {
    GnuTarTestingRetrieveJob fileToRecall(fSeq, expectedPayload.size(), cta::PositioningMethod::ByBlock, blockId);
    return readJob(session, fileToRecall, expectedBlockSize);
  }

  static std::string
  readJob(cta::tape::tapeFile::ReadSession& session, const cta::RetrieveJob& fileToRecall, size_t expectedBlockSize) {
    const auto reader = cta::tape::tapeFile::FileReaderFactory::create(session, fileToRecall);
    const auto blockSize = reader->getBlockSize();
    EXPECT_EQ(blockSize, expectedBlockSize);

    std::string result;
    std::vector<char> data(blockSize);
    try {
      while (true) {
        const auto bytesRead = reader->readNextDataBlock(data.data(), blockSize);
        result.append(data.data(), bytesRead);
      }
    } catch (const cta::tape::tapeFile::EndOfFile&) {
      // Expected end of the file
    }
    return result;
  }

  cta::tape::drive::FakeDrive m_drive;
};

TEST_F(GnuTarTapeFileTest, canReadPayloadFromFakeDrive) {
  const std::string payload = "Hello World!";
  writeTarTapeFile(m_drive, simpleArchive("my_file.dat", payload), TAR_RECORD_SIZE);

  const auto session = makeSession();
  ASSERT_NE(session, nullptr);
  ASSERT_EQ(readFile(*session, 1, TAR_RECORD_SIZE, payload), payload);
  ASSERT_EQ(session->getCurrentFseq(), 2u);
  ASSERT_EQ(session->getCurrentFilePart(), cta::tape::tapeFile::PartOfFile::Header);
}

TEST_F(GnuTarTapeFileTest, canReadPayloadSpanningSeveralRecords) {
  std::string payload;
  for (size_t i = 0; i < 5 * TAR_RECORD_SIZE + 123; ++i) {
    payload.push_back(static_cast<char>('a' + i % 26));
  }
  writeTarTapeFile(m_drive, simpleArchive("big_file.dat", payload), TAR_RECORD_SIZE);

  const auto session = makeSession();
  ASSERT_EQ(readFile(*session, 1, TAR_RECORD_SIZE, payload), payload);
}

TEST_F(GnuTarTapeFileTest, canReadLargeBlockingFactor) {
  // tar -b 8192 writes 4 MiB records
  constexpr size_t largeRecordSize = 8192 * GnuTarHeader::BLOCKSIZE;
  std::string payload;
  for (size_t i = 0; i < largeRecordSize + 4321; ++i) {
    payload.push_back(static_cast<char>('A' + i % 26));
  }
  writeTarTapeFile(m_drive, simpleArchive("b8192.dat", payload), largeRecordSize);
  writeTarTapeFile(m_drive, simpleArchive("next.dat", "next archive"), largeRecordSize);

  const auto session = makeSession();
  ASSERT_EQ(readFile(*session, 1, largeRecordSize, payload), payload);
  ASSERT_EQ(readFile(*session, 2, largeRecordSize, "next archive"), "next archive");
}

TEST_F(GnuTarTapeFileTest, canReadEmptyFile) {
  writeTarTapeFile(m_drive, simpleArchive("empty.dat", ""), TAR_RECORD_SIZE);

  const auto session = makeSession();
  ASSERT_EQ(readFile(*session, 1, TAR_RECORD_SIZE, ""), "");
}

TEST_F(GnuTarTapeFileTest, skipsGnuLongNameAndVolumeHeaders) {
  const std::string longName(150, 'n');
  const std::string payload = "payload after long name";
  std::vector<uint8_t> archive;
  appendMember(archive, "GT0001", "", GnuTarHeader::TYPE_GNU_VOLUME);
  appendMember(archive, "././@LongLink", longName + '\0', GnuTarHeader::TYPE_GNU_LONGNAME);
  appendMember(archive, longName.substr(0, 100), payload, GnuTarHeader::TYPE_REGULAR);
  writeTarTapeFile(m_drive, archive, TAR_RECORD_SIZE);

  const auto session = makeSession();
  ASSERT_EQ(readFile(*session, 1, TAR_RECORD_SIZE, payload), payload);
}

TEST_F(GnuTarTapeFileTest, canPositionForwardAndBackToFirstFile) {
  writeTarTapeFile(m_drive, simpleArchive("f1", "first archive"), TAR_RECORD_SIZE);
  writeTarTapeFile(m_drive, simpleArchive("f2", "second archive"), 2 * TAR_RECORD_SIZE);
  writeTarTapeFile(m_drive, simpleArchive("f3", "third archive"), TAR_RECORD_SIZE);

  const auto session = makeSession();
  ASSERT_EQ(readFile(*session, 3, TAR_RECORD_SIZE, "third archive"), "third archive");  // skip two file marks forward
  ASSERT_EQ(readFile(*session, 1, TAR_RECORD_SIZE, "first archive"), "first archive");  // back to BOT
  ASSERT_EQ(readFile(*session, 2, 2 * TAR_RECORD_SIZE, "second archive"), "second archive");  // already in place
}

namespace {
// Three archives with different record sizes and multi-record payloads, so that block IDs are not trivial
struct ThreeArchiveTape {
  std::string payload1 = std::string(3 * TAR_RECORD_SIZE + 17, '1');
  std::string payload2 = std::string(TAR_RECORD_SIZE + 5, '2');
  std::string payload3 = "third archive";
  uint32_t blockId1 = 0;
  uint32_t blockId2 = 0;
  uint32_t blockId3 = 0;

  explicit ThreeArchiveTape(cta::tape::drive::FakeDrive& drive) {
    blockId1 = writeTarTapeFile(drive, simpleArchive("f1", payload1), TAR_RECORD_SIZE);
    blockId2 = writeTarTapeFile(drive, simpleArchive("f2", payload2), 2 * TAR_RECORD_SIZE);
    blockId3 = writeTarTapeFile(drive, simpleArchive("f3", payload3), TAR_RECORD_SIZE);
  }
};
}  // namespace

TEST_F(GnuTarTapeFileTest, canPositionByBlockIdInAnyOrder) {
  const ThreeArchiveTape tape(m_drive);
  ASSERT_EQ(tape.blockId1, 0u);
  ASSERT_EQ(tape.blockId2, 5u);  // 4 records + 1 file mark
  ASSERT_EQ(tape.blockId3, 7u);  // + 1 record + 1 file mark

  const auto session = makeSession();
  ASSERT_EQ(readFileByBlockId(*session, 3, tape.blockId3, TAR_RECORD_SIZE, tape.payload3), tape.payload3);
  ASSERT_EQ(readFileByBlockId(*session, 1, tape.blockId1, TAR_RECORD_SIZE, tape.payload1), tape.payload1);
  ASSERT_EQ(readFileByBlockId(*session, 2, tape.blockId2, 2 * TAR_RECORD_SIZE, tape.payload2), tape.payload2);
  ASSERT_EQ(session->getCurrentFseq(), 3u);
  ASSERT_EQ(session->getCurrentFilePart(), cta::tape::tapeFile::PartOfFile::Header);
}

TEST_F(GnuTarTapeFileTest, blockIdSkipsLocateWhenReadingInTapeOrder) {
  const ThreeArchiveTape tape(m_drive);

  const auto session = makeSession();
  const auto locatesBefore = m_drive.getBlockIdPositioningCount();
  ASSERT_EQ(readFileByBlockId(*session, 1, tape.blockId1, TAR_RECORD_SIZE, tape.payload1), tape.payload1);
  ASSERT_EQ(readFileByBlockId(*session, 2, tape.blockId2, 2 * TAR_RECORD_SIZE, tape.payload2), tape.payload2);
  ASSERT_EQ(readFileByBlockId(*session, 3, tape.blockId3, TAR_RECORD_SIZE, tape.payload3), tape.payload3);
  // The session starts at BOT (block 0) and each read ends at the start of the next archive: no locate needed
  ASSERT_EQ(m_drive.getBlockIdPositioningCount(), locatesBefore);

  // Going back requires one locate
  ASSERT_EQ(readFileByBlockId(*session, 1, tape.blockId1, TAR_RECORD_SIZE, tape.payload1), tape.payload1);
  ASSERT_EQ(m_drive.getBlockIdPositioningCount(), locatesBefore + 1);
}

TEST_F(GnuTarTapeFileTest, fallsBackToFseqWhenNoBlockIdStored) {
  const ThreeArchiveTape tape(m_drive);

  // Catalogue imported without block IDs: BLOCK_ID is 0 for every file
  // (FakeDrive's backward file mark spacing is not reliable at end of data, so only forward and BOT moves here)
  const auto session = makeSession();
  ASSERT_EQ(readFileByBlockId(*session, 2, 0, 2 * TAR_RECORD_SIZE, tape.payload2), tape.payload2);
  ASSERT_EQ(readFileByBlockId(*session, 1, 0, TAR_RECORD_SIZE, tape.payload1), tape.payload1);
  ASSERT_EQ(readFileByBlockId(*session, 3, 0, TAR_RECORD_SIZE, tape.payload3), tape.payload3);
}

TEST_F(GnuTarTapeFileTest, rejectsWrongBlockIdAndRecovers) {
  const ThreeArchiveTape tape(m_drive);
  const auto session = makeSession();

  // Block ID of archive 2 given for file 3: the tar member size does not match the catalogue size
  {
    GnuTarTestingRetrieveJob job(3, tape.payload3.size(), cta::PositioningMethod::ByBlock, tape.blockId2);
    ASSERT_THROW(cta::tape::tapeFile::FileReaderFactory::create(*session, job), cta::tape::tapeFile::TapeFormatError);
  }
  // Block ID pointing inside archive 1's payload: no tar header there
  {
    GnuTarTestingRetrieveJob job(1, tape.payload1.size(), cta::PositioningMethod::ByBlock, tape.blockId1 + 1);
    ASSERT_THROW(cta::tape::tapeFile::FileReaderFactory::create(*session, job), cta::tape::tapeFile::TapeFormatError);
  }
  // A failed block ID positioning must not corrupt the session: both methods still work afterwards
  ASSERT_FALSE(session->isCorrupted());
  ASSERT_EQ(readFileByBlockId(*session, 3, tape.blockId3, TAR_RECORD_SIZE, tape.payload3), tape.payload3);
  {
    GnuTarTestingRetrieveJob job(1, tape.payload1.size(), cta::PositioningMethod::ByBlock, tape.blockId1 + 1);
    ASSERT_THROW(cta::tape::tapeFile::FileReaderFactory::create(*session, job), cta::tape::tapeFile::TapeFormatError);
  }
  ASSERT_EQ(readFileByBlockId(*session, 2, 0, 2 * TAR_RECORD_SIZE, tape.payload2), tape.payload2);  // fSeq fallback
}

TEST_F(GnuTarTapeFileTest, rejectsSizeMismatchByFseq) {
  writeTarTapeFile(m_drive, simpleArchive("f1", "some data"), TAR_RECORD_SIZE);

  const auto session = makeSession();
  GnuTarTestingRetrieveJob job(1, 12345);
  ASSERT_THROW(cta::tape::tapeFile::FileReaderFactory::create(*session, job), cta::tape::tapeFile::TapeFormatError);
}

TEST_F(GnuTarTapeFileTest, rejectsBadChecksum) {
  auto archive = simpleArchive("corrupt.dat", "data");
  archive[0] = 'X';  // invalidate the checksum without touching the magic
  writeTarTapeFile(m_drive, archive, TAR_RECORD_SIZE);

  const auto session = makeSession();
  GnuTarTestingRetrieveJob fileToRecall(1, 4);
  ASSERT_THROW(cta::tape::tapeFile::FileReaderFactory::create(*session, fileToRecall),
               cta::tape::tapeFile::TapeFormatError);
}

TEST_F(GnuTarTapeFileTest, rejectsWrongVolumeLabel) {
  std::vector<uint8_t> archive;
  appendMember(archive, "OTHER1", "", GnuTarHeader::TYPE_GNU_VOLUME);
  appendMember(archive, "f1", "data", GnuTarHeader::TYPE_REGULAR);
  writeTarTapeFile(m_drive, archive, TAR_RECORD_SIZE);

  ASSERT_THROW(makeSession(), cta::tape::tapeFile::TapeFormatError);
}

TEST_F(GnuTarTapeFileTest, rejectsNonTarTape) {
  std::vector<uint8_t> notTar(TAR_RECORD_SIZE, 'Z');
  m_drive.writeBlock(notTar.data(), notTar.size());
  m_drive.writeSyncFileMarks(1);

  ASSERT_THROW(makeSession(), cta::tape::tapeFile::TapeFormatError);
}

TEST(GnuTarHeaderTest, helpers) {
  ASSERT_EQ(GnuTarHeader::paddedSize(0), 0u);
  ASSERT_EQ(GnuTarHeader::paddedSize(1), 512u);
  ASSERT_EQ(GnuTarHeader::paddedSize(512), 512u);
  ASSERT_EQ(GnuTarHeader::paddedSize(513), 1024u);

  std::vector<uint8_t> zero(GnuTarHeader::BLOCKSIZE, 0);
  ASSERT_TRUE(GnuTarHeader::isZeroBlock(zero.data(), zero.size()));
  GnuTarHeader header;
  ASSERT_EQ(header.decode(zero.data(), zero.size()), 0u);

  auto block = makeTarHeader("file", 42, GnuTarHeader::TYPE_REGULAR);
  ASSERT_EQ(header.decode(block.data(), block.size()), GnuTarHeader::BLOCKSIZE);
  ASSERT_TRUE(header.valid());
  ASSERT_TRUE(header.isRegularFile());
  ASSERT_EQ(header.m_strName, "file");
  ASSERT_EQ(header.m_ui64FileSize, 42u);
}

TEST(GnuTarHeaderTest, decodesBase256Size) {
  auto block = makeTarHeader("huge", 0, GnuTarHeader::TYPE_REGULAR);
  // Rewrite the size field in GNU base-256 (> 8 GiB files) and recompute the checksum
  std::memset(block.data() + GnuTarHeader::SIZE_OFFSET, 0, 12);
  block[GnuTarHeader::SIZE_OFFSET] = 0x80;
  const uint64_t size = 10ULL * 1024 * 1024 * 1024;
  for (size_t i = 0; i < 8; ++i) {
    block[GnuTarHeader::SIZE_OFFSET + 11 - i] = static_cast<uint8_t>(size >> (8 * i));
  }
  updateChecksum(block);

  GnuTarHeader header;
  ASSERT_EQ(header.decode(block.data(), block.size()), GnuTarHeader::BLOCKSIZE);
  ASSERT_EQ(header.m_ui64FileSize, size);
}

}  // namespace unitTests
