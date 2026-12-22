/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "taped/file/Exceptions.hpp"
#include "taped/file/FileReader.hpp"
#include "taped/file/gnutar/GnuTarFileHeaderStructure.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

namespace cta::tape::tapeFile {

/**
 * Reads the first regular file out of a GNU/POSIX tar archive on tape.
 *
 * Expected tape layout: each CTA fSeq is one tape file containing one tar archive, terminated by a file mark.
 * There is no volume label, so fSeq 1 starts at BOT. Tar records (blocking factor * 512 bytes) are read as tape
 * blocks; the tar headers and payload are re-assembled from them independently of the record size.
 *
 * Positioning: by block ID (SCSI logical object ID of the archive's first record, e.g. from "mt tell") when the
 * catalogue holds one, otherwise by fSeq (counting file marks). In both cases the size of the tar member found
 * must match the catalogue file size.
 */
class GnuTarFileReader : public FileReader {
public:
  GnuTarFileReader(ReadSession& rs, const cta::RetrieveJob& fileToRecall);

  ~GnuTarFileReader() override = default;

  size_t readNextDataBlock(void* data, const size_t size) override;

private:
  GnuTarHeader m_tarHeader;
  uint64_t m_ui64BytesReturned = 0;
  std::vector<uint8_t> m_readBuffer;  // One tape record, allocated once
  std::vector<uint8_t> m_pending;     // Bytes read from tape but not consumed yet
  size_t m_pendingOffset = 0;
  bool m_reachedFileMark = false;
  bool m_payloadComplete = false;
  uint64_t m_expectedFileSize = 0;        // Size the catalogue expects for the file being recalled
  std::optional<uint32_t> m_startBlockId;  // Block ID of the first record of the archive, when known
  uint64_t m_recordsRead = 0;              // Tape records (excluding the file mark) read from this archive

  void setPositioningMethod(const cta::PositioningMethod& newMethod);
  void positionByFseq(const cta::RetrieveJob& fileToRecall) override;
  void positionByBlockID(const cta::RetrieveJob& fileToRecall) override;
  void setBlockSize(size_t uiBlockSize);

  /** Drop already-consumed bytes from the front of the pending buffer */
  void compactPending();
  size_t pendingSize() const;
  const uint8_t* pendingData() const;
  void consumePending(size_t count);
  /** Read one more tape block into the pending buffer. @return false when a file mark was read */
  bool fillPending();
  /** Make sure at least count bytes are pending, or throw TapeFormatError */
  void ensurePending(size_t count);
  /** Skip count bytes of the archive (possibly spanning several tape blocks) */
  void skipBytes(uint64_t count);
  void parseHeadersUntilRegularFile();
  void skipToFileMark();
  void finishFile();
};

}  // namespace cta::tape::tapeFile
