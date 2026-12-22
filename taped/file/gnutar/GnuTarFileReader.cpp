/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "taped/file/gnutar/GnuTarFileReader.hpp"

#include "common/exception/InvalidArgument.hpp"
#include "scheduler/RetrieveJob.hpp"
#include "taped/drive/DriveInterface.hpp"
#include "taped/file/ReadSession.hpp"

#include <algorithm>
#include <cstring>
#include <limits>
#include <optional>
#include <sstream>

namespace cta::tape::tapeFile {

GnuTarFileReader::GnuTarFileReader(ReadSession& rs, const cta::RetrieveJob& fileToRecall)
    : FileReader(rs, fileToRecall) {
  // cta-taped requests positioning by block ID. That is honoured when the catalogue holds a block ID for the
  // file (see positionByBlockID), otherwise we fall back to positioning by fSeq (counting file marks).
}

void GnuTarFileReader::setPositioningMethod(const cta::PositioningMethod& newMethod) {
  m_positionCommandCode = newMethod;
}

void GnuTarFileReader::positionByFseq(const cta::RetrieveJob& fileToRecall) {
  if (m_session.getCurrentFilePart() != PartOfFile::Header) {
    m_session.setCorrupted();
    throw SessionCorrupted();
  }
  // Make sure the session state is advanced to cover our failures
  // and allow next call to position to discover we failed half way
  m_session.setCurrentFilePart(PartOfFile::HeaderProcessing);

  const auto targetFSeq = fileToRecall.selectedTapeFile().fSeq;
  if (targetFSeq < 1) {
    std::ostringstream err;
    err << "Unexpected fileId. fSeq expected >=1, got: " << targetFSeq << ")";
    throw cta::exception::InvalidArgument(err.str());
  }
  m_expectedFileSize = fileToRecall.archiveFile.fileSize;

  // The block ID of the start of the archive is only known if we do not move, or when going back to BOT
  std::optional<uint32_t> startBlockId;
  const int64_t fSeqDelta = static_cast<int64_t>(targetFSeq) - static_cast<int64_t>(m_session.getCurrentFseq());
  if (fSeqDelta == 0) {
    startBlockId = m_session.getCurrentBlockId();
  } else if (fSeqDelta > 0) {
    // One file mark per tar archive
    m_session.m_drive.spaceFileMarksForward(static_cast<uint32_t>(fSeqDelta));
  } else if (targetFSeq == 1) {
    // No volume label (and so no file mark) before the first archive: go back to BOT
    m_session.m_drive.rewind();
    startBlockId = 0;
  } else {
    // Skip back over |delta| + 1 file marks, then read the last one to land on the EOT side of it
    m_session.m_drive.spaceFileMarksBackwards(static_cast<uint32_t>(-fSeqDelta) + 1);
    m_session.m_drive.readFileMark("[GnuTarFileReader::positionByFseq] Reading file mark before the target archive");
  }
  m_session.setCurrentFseq(static_cast<uint32_t>(targetFSeq));
  m_startBlockId = startBlockId;
  m_session.invalidateCurrentBlockId();  // Updated again in finishFile() if the start block ID is known

  parseHeadersUntilRegularFile();
}

void GnuTarFileReader::positionByBlockID(const cta::RetrieveJob& fileToRecall) {
  const auto& tapeFile = fileToRecall.selectedTapeFile();

  // GNU tar tapes imported without block IDs have BLOCK_ID 0 for every file. Block 0 is only meaningful for the
  // first archive (which starts at BOT); for any other file fall back to positioning by fSeq.
  if (tapeFile.blockId == 0 && tapeFile.fSeq != 1) {
    if (m_session.getCurrentFilePart() != PartOfFile::Header) {
      // A previous block ID read did not complete: the fSeq bookkeeping is unreliable, restart from BOT
      m_session.m_drive.rewind();
      m_session.setCurrentFseq(1);
      m_session.setCurrentBlockId(0);
      m_session.setCurrentFilePart(PartOfFile::Header);
    }
    setPositioningMethod(cta::PositioningMethod::ByFSeq);
    positionByFseq(fileToRecall);
    return;
  }

  if (tapeFile.blockId > std::numeric_limits<uint32_t>::max()) {
    std::ostringstream ex_str;
    ex_str << "[GnuTarFileReader::positionByBlockID] Block id larger than the supported uint32_t limit: "
           << tapeFile.blockId;
    throw cta::exception::Exception(ex_str.str());
  }
  const auto targetBlockId = static_cast<uint32_t>(tapeFile.blockId);
  m_expectedFileSize = fileToRecall.archiveFile.fileSize;

  // Skip the locate when the previous read left the tape exactly at the start of the wanted archive
  const bool skipLocate =
    m_session.getCurrentFilePart() == PartOfFile::Header && m_session.isCurrentBlockId(targetBlockId);

  // Make sure the session state is advanced to cover our failures
  m_session.setCurrentFilePart(PartOfFile::HeaderProcessing);
  if (!skipLocate) {
    m_session.m_drive.positionToLogicalObject(targetBlockId);
  }
  m_session.setCurrentFseq(static_cast<uint32_t>(tapeFile.fSeq));
  m_startBlockId = targetBlockId;
  m_session.invalidateCurrentBlockId();  // Updated again in finishFile()

  parseHeadersUntilRegularFile();
}

void GnuTarFileReader::setBlockSize(size_t uiBlockSize) {
  if (uiBlockSize < GnuTarHeader::BLOCKSIZE) {
    std::ostringstream ex_str;
    ex_str << "[GnuTarFileReader::setBlockSize] invalid tar record size: " << uiBlockSize;
    throw TapeFormatError(ex_str.str());
  }
  m_currentBlockSize = uiBlockSize;
}

void GnuTarFileReader::compactPending() {
  if (m_pendingOffset == 0) {
    return;
  }
  m_pending.erase(m_pending.begin(), m_pending.begin() + static_cast<std::ptrdiff_t>(m_pendingOffset));
  m_pendingOffset = 0;
}

size_t GnuTarFileReader::pendingSize() const {
  return m_pending.size() - m_pendingOffset;
}

const uint8_t* GnuTarFileReader::pendingData() const {
  return m_pending.data() + m_pendingOffset;
}

void GnuTarFileReader::consumePending(size_t count) {
  m_pendingOffset += std::min(count, pendingSize());
  if (m_pendingOffset == m_pending.size()) {
    m_pending.clear();
    m_pendingOffset = 0;
  }
}

bool GnuTarFileReader::fillPending() {
  if (m_reachedFileMark) {
    return false;
  }
  compactPending();
  if (m_readBuffer.empty()) {
    m_readBuffer.resize(GnuTarHeader::MAX_TAPE_BLOCK_SIZE);
  }
  const auto bytesRead = m_session.m_drive.readBlock(m_readBuffer.data(), m_readBuffer.size());
  if (bytesRead < 0) {
    throw TapeMediaError("[GnuTarFileReader::fillPending] error reading tape block");
  }
  m_pending.insert(m_pending.end(), m_readBuffer.begin(), m_readBuffer.begin() + bytesRead);
  if (bytesRead == 0) {
    // A zero-length read means we just went over the file mark terminating the archive
    m_reachedFileMark = true;
    return false;
  }
  ++m_recordsRead;
  if (m_currentBlockSize == 0) {
    // The first record defines the tar blocking factor used to size memory blocks
    setBlockSize(static_cast<size_t>(bytesRead));
  }
  return true;
}

void GnuTarFileReader::ensurePending(size_t count) {
  while (pendingSize() < count) {
    if (!fillPending()) {
      std::ostringstream ex_str;
      ex_str << "[GnuTarFileReader::ensurePending] unexpected file mark inside tar archive (needed " << count
             << " bytes, " << pendingSize() << " available)";
      throw TapeFormatError(ex_str.str());
    }
  }
}

void GnuTarFileReader::skipBytes(uint64_t count) {
  while (count > 0) {
    if (pendingSize() == 0) {
      ensurePending(1);
    }
    const auto chunk = static_cast<size_t>(std::min<uint64_t>(count, pendingSize()));
    consumePending(chunk);
    count -= chunk;
  }
}

void GnuTarFileReader::parseHeadersUntilRegularFile() {
  while (true) {
    ensurePending(GnuTarHeader::BLOCKSIZE);
    GnuTarHeader header;
    if (header.decode(pendingData(), pendingSize()) == 0) {
      throw TapeFormatError("[GnuTarFileReader::parseHeadersUntilRegularFile] end of tar archive reached before "
                            "finding a regular file");
    }
    consumePending(GnuTarHeader::BLOCKSIZE);

    if (header.isRegularFile()) {
      m_tarHeader = header;
      break;
    }
    if (header.isSparse()) {
      throw TapeFormatError("[GnuTarFileReader::parseHeadersUntilRegularFile] GNU sparse files are not supported");
    }
    // Metadata (long names, PAX headers, volume label), directories, links...: skip the header's data blocks
    skipBytes(GnuTarHeader::paddedSize(header.m_ui64FileSize));
  }

  // Safety net against wrong block IDs / fSeqs in the catalogue: the archive found on tape must hold a file of the
  // size the catalogue expects, otherwise we would recall another file's data.
  if (m_tarHeader.m_ui64FileSize != m_expectedFileSize) {
    std::ostringstream ex_str;
    ex_str << "[GnuTarFileReader::parseHeadersUntilRegularFile] size mismatch for fSeq " << m_session.getCurrentFseq();
    if (m_startBlockId) {
      ex_str << " (block ID " << *m_startBlockId << ")";
    }
    ex_str << ": tar member \"" << m_tarHeader.m_strName << "\" has " << m_tarHeader.m_ui64FileSize
           << " bytes, catalogue expects " << m_expectedFileSize;
    throw TapeFormatError(ex_str.str());
  }

  m_ui64BytesReturned = 0;
  m_payloadComplete = (m_tarHeader.m_ui64FileSize == 0);
  // We are now at the beginning of the file payload
  m_session.setCurrentFilePart(PartOfFile::Payload);
}

size_t GnuTarFileReader::readNextDataBlock(void* data, const size_t size) {
  if (m_payloadComplete) {
    finishFile();
    // the following is a normal day exception: end of files exceptions are thrown at the end of each file being read
    throw EndOfFile();
  }
  if (size < m_currentBlockSize) {
    throw WrongBlockSize();
  }

  if (pendingSize() == 0) {
    ensurePending(1);
  }
  const uint64_t remaining = m_tarHeader.m_ui64FileSize - m_ui64BytesReturned;
  const auto bytesToCopy = static_cast<size_t>(std::min<uint64_t>({size, remaining, pendingSize()}));
  std::memcpy(data, pendingData(), bytesToCopy);
  consumePending(bytesToCopy);
  m_ui64BytesReturned += bytesToCopy;
  if (m_ui64BytesReturned == m_tarHeader.m_ui64FileSize) {
    m_payloadComplete = true;
  }
  return bytesToCopy;
}

void GnuTarFileReader::skipToFileMark() {
  // Discard the payload padding, any further archive members and the end-of-archive zero blocks
  m_pending.clear();
  m_pendingOffset = 0;
  while (fillPending()) {
    m_pending.clear();
    m_pendingOffset = 0;
  }
}

void GnuTarFileReader::finishFile() {
  if (m_session.getCurrentFilePart() == PartOfFile::Header) {
    return;  // Already done
  }
  m_session.setCurrentFilePart(PartOfFile::Trailer);
  skipToFileMark();
  m_session.setCurrentFseq(m_session.getCurrentFseq() + 1);  // moving on to the next archive
  if (m_startBlockId) {
    // Records of this archive + its file mark: the tape is now at the first block of the next archive, which lets
    // the next block ID recall skip its locate when files are read in tape order
    const uint64_t nextBlockId = static_cast<uint64_t>(*m_startBlockId) + m_recordsRead + 1;
    if (nextBlockId <= std::numeric_limits<uint32_t>::max()) {
      m_session.setCurrentBlockId(static_cast<uint32_t>(nextBlockId));
    }
  }
  m_session.setCurrentFilePart(PartOfFile::Header);
}

}  // namespace cta::tape::tapeFile
