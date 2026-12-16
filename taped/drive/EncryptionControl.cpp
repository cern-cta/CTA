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
  auto keyName = volInfo.encryptionKeyName;
  if (m_keyStore && isWriteSession && !keyName) {
    const auto pool = catalogue.TapePool()->getTapePool(volInfo.tapePool);
    if (!pool) {
      throw exception::UserError(std::format("Tape pool not found: {}", volInfo.tapePool));
    }
    keyName = pool->encryptionKeyName;
    if (pool->encryption && !keyName) {
      throw exception::UserError(std::format("Encrypted tape pool {} has no encryption key name", volInfo.tapePool));
    }
  }

  if (!m_keyStore || !keyName) {
    disable(drive);
    return {false, "", ""};
  }

  const auto key = m_keyStore->getKey(*keyName);
  if (!volInfo.encryptionKeyName) {
    common::dataStructures::SecurityIdentity admin;
    admin.username = "cta-taped " + drive.info.driveName;
    admin.host = utils::getShortHostname();

    try {
      catalogue.Tape()->modifyTapeEncryptionKeyName(admin, volInfo.vid, *keyName);
    } catch (const cta::catalogue::UserSpecifiedANonEmptyTapeForEncryptionKey&) {
      const std::string disabledReason = "[cta-taped] forbidden to set an encryption key on a non empty tape.";

      catalogue.Tape()->modifyTapeState(admin,
                                        volInfo.vid,
                                        cta::common::dataStructures::Tape::DISABLED,
                                        cta::common::dataStructures::Tape::ACTIVE,
                                        disabledReason);

      throw;
    }
  }

  drive.setEncryptionKey(key);
  return {true, *keyName, m_keyStore->path().string()};
}

bool EncryptionControl::disable(drive::DriveInterface& drive) const {
  return drive.clearEncryptionKey();
}

}  // namespace cta::tape::daemon
