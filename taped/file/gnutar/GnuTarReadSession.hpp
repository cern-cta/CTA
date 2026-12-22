/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "taped/file/ReadSession.hpp"
#include "taped/session/VolumeInfo.hpp"

namespace cta::tape::tapeFile {

/**
 * Read session for tapes written with GNU tar (and POSIX ustar).
 *
 * Read-only: GNU tar does not write a volume label, so the first tape file (fSeq 1) starts at BOT.
 * Each tape file (terminated by a file mark) is expected to be one tar archive.
 */
class GnuTarReadSession : public ReadSession {
public:
  GnuTarReadSession(drive::DriveInterface& drive, const daemon::VolumeInfo& volInfo, const bool useLbp);

  ~GnuTarReadSession() override = default;
};

}  // namespace cta::tape::tapeFile
