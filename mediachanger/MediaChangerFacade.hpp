/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/log/Logger.hpp"
#include "mediachanger/LibrarySlot.hpp"
#include "mediachanger/RmcProxy.hpp"

#include <filesystem>
#include <memory>
#include <string>

namespace cta::mediachanger {

class MediaChangerFacadeImpl;

/// Selects hardware/operator media changing or a filesystem-backed virtual library.
class MediaChangerFacade {
public:
  /// Route requests to rmcd or the operator console according to the library slot.
  MediaChangerFacade(const RmcProxy& rmcProxy, log::Logger& log);

  /// Move virtual cartridges under stressBaseDir/contents/<logicalLibraryName>.
  MediaChangerFacade(std::string driveName,
                     std::string logicalLibraryName,
                     std::filesystem::path stressBaseDir,
                     log::Logger& log);

  MediaChangerFacade(MediaChangerFacade&&) noexcept;
  MediaChangerFacade& operator=(MediaChangerFacade&&) noexcept;
  MediaChangerFacade(const MediaChangerFacade&) = delete;
  MediaChangerFacade& operator=(const MediaChangerFacade&) = delete;

  ~MediaChangerFacade();

  /**
   * Requests the media changer to mount the specified tape for read-only
   * access into the drive in the specified library slot.
   *
   * Please note that this method provides a best-effort service because not all
   * media changers support read-only mounts.
   *
   * @param vid  The volume identifier of the tape.
   * @param slot The library slot containing the tape drive.
   */
  void mountTapeReadOnly(const std::string& vid, const LibrarySlot& slot);

  /**
   * Requests the media changer to mount the specified tape for read/write
   * access into the drive in the specified library slot.
   *
   * @param vid  The volume identifier of the tape.
   * @param slot The library slot containing the tape drive.
   */
  void mountTapeReadWrite(const std::string& vid, const LibrarySlot& slot);

  /**
   * Requests the media changer to dismount the specified tape from the
   * drive in the specified library slot.
   *
   * @param vid  The volume identifier of the tape.
   * @param slot The library slot containing the tape drive.
   */
  void dismountTape(const std::string& vid, const LibrarySlot& slot);

private:
  std::unique_ptr<MediaChangerFacadeImpl> m_impl;
};

}  // namespace cta::mediachanger
