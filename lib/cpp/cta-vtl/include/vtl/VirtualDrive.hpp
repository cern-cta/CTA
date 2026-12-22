/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/exception/Exception.hpp"
#include "vtl/InMemoryTape.hpp"
#include "vtl/VirtualLibraryConfig.hpp"
#include "vtl/VirtualLibraryLayout.hpp"

#include <chrono>
#include <filesystem>
#include <map>
#include <optional>
#include <string>
#include <string_view>

namespace cta::vtl {

/// The requested cartridge cannot be opened or there is no open cartridge session.
CTA_GENERATE_EXCEPTION_CLASS(CartridgeNotReady);

/// A deliberately injected fault, raised at the HDR1 label of one file.
/// Thrown only when the media type sets a failure rate. The session layer applies its normal
/// error policy: a write session ends, a read fails the one file. See maybeInjectFault().
CTA_GENERATE_EXCEPTION_CLASS(InjectedTransferFault);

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

  /// Persist the mounted cartridge only when its media type enables persist_on_flush.
  void flush();

  void writeFileMarks(size_t count);

  void readFileMark(const std::string& ctx) { session().m_tape.readFileMark(ctx); }

  bool isAtBOT() { return session().m_tape.isAtBOT(); }

  bool isAtEOD() { return session().m_tape.isAtEOD(); }

  bool isTapeBlank() { return session().m_tape.isTapeBlank(); }

private:
  /// State owned by a drive's open cartridge session; filesystem markers describe physical state.
  struct VirtualTapeSession {
    std::filesystem::path m_path;
    InMemoryTape m_tape;
    VirtualMediaSimulationConfig m_simulation;
    bool m_dirty = false;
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

  /// Throw InjectedTransferFault for an eligible, unclaimed file at its HDR1 label.
  void maybeInjectFault(std::string_view block, double rate, const char* kind) const;

  /// Atomically claim the one fault of a file; false when an earlier attempt spent it.
  bool tryClaimFaultOnce(const char* kind, const std::string& fileId) const;

  /// The archive file id that an HDR1 label names, or empty for anything else.
  static std::string extractFileIdFromHDR1(std::string_view block);

  // Magic word and format version written at the beginning of each .tape file.
  static constexpr uint32_t k_magic = 0x43544150;  // 'CTAP'
  static constexpr uint32_t k_version = 2;

  // Save pending changes via an atomic tmp+rename; clear the dirty flag only after publication succeeds.
  static void savePendingChanges(VirtualTapeSession& session);

  // Prepare cartridge contents without modifying the active session; an empty file is a blank tape.
  static InMemoryTape loadTape(const std::filesystem::path& tapePath, uint64_t capacity);

  // Load shared media-type definitions; throws if missing or invalid.
  void parseMediaTypes();

  // Resolve cartridge metadata; throws if missing, invalid or referencing an unknown type.
  const VirtualMediaTypeConfig& infoForVid(const std::string& vid) const;
};

}  // namespace cta::vtl
