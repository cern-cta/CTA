/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "EncryptionKeyStore.hpp"
#include "taped/session/VolumeInfo.hpp"

#include <optional>
#include <string>

namespace cta::catalogue {
class Catalogue;
}

namespace cta::tape::drive {
class DriveInterface;
}

namespace cta::tape::daemon {

/// Configure drive encryption using the key name recorded on the tape or its pool.
class EncryptionControl {
public:
  struct EncryptionStatus {
    bool on;
    std::string keyName;
    std::string keyFile;
  };

  /// An enabled controller requires an absolute key file path.
  EncryptionControl(bool useEncryption, const std::string& keyFile);

  /// Clear encryption for unencrypted mounts. For new encrypted writes, validate the key before recording its name.
  /// Reject mounts requiring encryption when daemon encryption is disabled.
  /// If the catalogue rejects assignment to a nonempty tape, attempt to disable the tape and propagate the error.
  EncryptionStatus tryEnable(drive::DriveInterface& drive,
                             const VolumeInfo& volInfo,
                             catalogue::Catalogue& catalogue,
                             bool isWriteSession = false) const;

  /// Return whether the drive cleared encryption parameters.
  bool disable(drive::DriveInterface& drive) const;

private:
  std::optional<EncryptionKeyStore> m_keyStore;
};

}  // namespace cta::tape::daemon
