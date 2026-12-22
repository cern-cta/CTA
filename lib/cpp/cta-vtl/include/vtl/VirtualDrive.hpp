/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/exception/Exception.hpp"
#include "vtl/InMemoryTape.hpp"
#include "vtl/TapePersistence.hpp"
#include "vtl/VirtualLibraryConfig.hpp"
#include "vtl/VirtualLibraryLayout.hpp"

#include <chrono>
#include <filesystem>
#include <map>
#include <optional>
#include <string>

namespace cta::vtl {

/// The requested cartridge cannot be opened or there is no open cartridge session.
CTA_GENERATE_EXCEPTION_CLASS(CartridgeNotReady);

enum class CartridgeState { Empty, Loaded, Unloaded };

/// Filesystem-backed drive with an in-memory cartridge session.
class VirtualDrive {
public:
  struct Transfers {
    uint64_t written = 0;
    uint64_t read = 0;
  };

  VirtualDrive(std::string driveName, std::string logicalLibraryName, std::filesystem::path baseDir);

  CartridgeState cartridgeState() const;

  bool hasTapeInPlace() const { return cartridgeState() == CartridgeState::Loaded; }

  bool hasSession() const { return m_session.has_value(); }

  /// Open the loaded cartridge, preserving the session if it is already open.
  void openTape();

  bool ignoredIncompleteBatch() const { return m_session && m_session->m_persistence.ignoredIncompleteBatch(); }

  Transfers transfers() { return session().m_transfers; }

  std::string getSerialNumber() const;

  /// Save pending cartridge changes, then remove the shared .loaded marker.
  /// The cartridge remains in the drive directory until robotic dismount.
  void unloadTape();

  // Tape I/O and positioning.

  /// Write a block, limiting the file rate at HDR1 labels when configured.
  void writeBlock(const void* data, size_t count);

  ssize_t readBlock(void* data, size_t count);

  /// Read one complete block, applying the configured file-rate limit at HDR1 labels.
  void readExactBlock(void* data, size_t count, const std::string& ctx);

  void positionToLogicalObject(uint32_t b) { session().m_tape.positionToLogicalObject(b); }

  uint32_t position() { return session().m_tape.position(); }

  void rewind() { session().m_tape.rewind(); }

  void spaceToEOM() { session().m_tape.spaceToEOM(); }

  void spaceFileMarksBackwards(size_t count) { session().m_tape.spaceFileMarksBackwards(count); }

  void spaceFileMarksForward(size_t count) { session().m_tape.spaceFileMarksForward(count); }

  /// Persist the mounted cartridge only when its media type enables save_tape_on_flush.
  void flush();

  void writeFileMarks(size_t count);

  void readFileMark(const std::string& ctx) { session().m_tape.readFileMark(ctx); }

  bool isAtBOT() { return session().m_tape.isAtBOT(); }

  bool isAtEOD() { return session().m_tape.isAtEOD(); }

  bool isTapeBlank() { return session().m_tape.isTapeBlank(); }

private:
  /// State owned by a drive's open cartridge session; filesystem markers describe physical state.
  struct VirtualTapeSession {
    VirtualTapeSession(const std::filesystem::path& path, const VirtualMediaTypeConfig& info)
        : m_persistence(path),
          m_tape(m_persistence.load(info.capacity_bytes)),
          m_simulation(info.simulation) {}

    TapePersistence m_persistence;
    InMemoryTape m_tape;
    VirtualMediaSimulationConfig m_simulation;
    Transfers m_transfers {};
    // A default timestamp means no file header has been transferred in this session.
    std::chrono::steady_clock::time_point m_lastWriteTime {};
    std::chrono::steady_clock::time_point m_lastReadTime {};
  };

  const std::string m_driveName;
  const VirtualLibraryLayout m_layout;

  // Media-type properties indexed by name, loaded once at construction.
  std::map<std::string, VirtualMediaTypeConfig> m_mediaTypes;

  std::optional<VirtualTapeSession> m_session;

  /// Require an open cartridge session for tape I/O and position queries.
  VirtualTapeSession& session();

  /// Sleep for the remaining file interval; idle time does not accumulate throttle debt.
  static void throttle(uint32_t rateHz, std::chrono::steady_clock::time_point& last);

  // Load shared media-type definitions; throws if missing or invalid.
  void parseMediaTypes();

  // Resolve cartridge metadata; throws if missing, invalid or referencing an unknown type.
  const VirtualMediaTypeConfig& infoForVid(const std::string& vid) const;
};

}  // namespace cta::vtl
