/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "EncryptionControl.hpp"

#include "DriveInterface.hpp"
#include "catalogue/Catalogue.hpp"
#include "catalogue/TapePool.hpp"
#include "common/dataStructures/SecurityIdentity.hpp"
#include "common/exception/UserError.hpp"
#include "common/utils/utils.hpp"

#include <format>

namespace cta::tape::daemon {

EncryptionControl::EncryptionControl(bool useEncryption, const std::string& keyFile) {
  if (useEncryption) {
    m_keyStore.emplace(keyFile);
  }
}

EncryptionControl::EncryptionStatus EncryptionControl::tryEnable(drive::DriveInterface& drive,
                                                                 const VolumeInfo& volInfo,
                                                                 catalogue::Catalogue& catalogue,
                                                                 bool isWriteSession) const {
  // If the tape already has a key associated with it, set it
  if (volInfo.encryptionKeyName) {
    if (!m_keyStore) {
      throw exception::UserError(std::format(
        "Tape {} requires encryption key '{}', but daemon encryption is disabled; enable encryption on this daemon",
        volInfo.vid,
        *volInfo.encryptionKeyName));
    }
    const auto& keyName = *volInfo.encryptionKeyName;
    drive.setEncryptionKey(m_keyStore->getKey(keyName));
    return {true, keyName, m_keyStore->path().string()};
  }

  // If we are not in a write session and the tape does not have a key associated with it
  // it means it's not encrypted so we disable it
  if (!isWriteSession) {
    disable(drive);
    return {false, "", ""};
  }

  // No key for the tape itself, so grab it from the tape pool
  // Should only work for tapes that are empty (check is further down)
  const auto pool = catalogue.TapePool()->getTapePool(volInfo.tapePool);
  if (!pool) {
    throw exception::UserError(std::format("Tape pool not found: {}", volInfo.tapePool));
  }
  // Pool requirements also apply when this daemon has encryption disabled.
  if (!m_keyStore && (pool->encryption || pool->encryptionKeyName)) {
    throw exception::UserError(
      std::format("Tape {} belongs to tape pool '{}' requiring encryption, but daemon encryption is disabled; "
                  "enable encryption on this daemon",
                  volInfo.vid,
                  volInfo.tapePool));
  }
  if (!pool->encryptionKeyName) {
    if (pool->encryption) {
      throw exception::UserError(std::format("Encrypted tape pool {} has no encryption key name", volInfo.tapePool));
    }
    disable(drive);
    return {false, "", ""};
  }

  // Record the key we will be using for the tape in the catalogue
  const auto& keyName = *pool->encryptionKeyName;
  const auto key = m_keyStore->getKey(keyName);
  common::dataStructures::SecurityIdentity admin;
  admin.username = "cta-taped " + drive.info.driveName;
  admin.host = utils::getShortHostname();
  try {
    catalogue.Tape()->modifyTapeEncryptionKeyName(admin, volInfo.vid, keyName);
  } catch (const cta::catalogue::UserSpecifiedANonEmptyTapeForEncryptionKey&) {
    // Not allowed to set encryption on tapes that already have data written
    // Otherwise you end up with a mix of encrypted and unencrypted data with no way of knowing which is which
    const std::string disabledReason = "[cta-taped] forbidden to set an encryption key on a non empty tape.";

    catalogue.Tape()->modifyTapeState(admin,
                                      volInfo.vid,
                                      cta::common::dataStructures::Tape::DISABLED,
                                      cta::common::dataStructures::Tape::ACTIVE,
                                      disabledReason);

    throw;
  }

  drive.setEncryptionKey(key);
  return {true, keyName, m_keyStore->path().string()};
}

bool EncryptionControl::disable(drive::DriveInterface& drive) const {
  return drive.clearEncryptionKey();
}

}  // namespace cta::tape::daemon
