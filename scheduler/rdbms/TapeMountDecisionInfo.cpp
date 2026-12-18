/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/TapeMountDecisionInfo.hpp"

#include "catalogue/Catalogue.hpp"
#include "common/dataStructures/TapeDrive.hpp"
#include "common/dataStructures/VirtualOrganization.hpp"
#include "common/exception/Exception.hpp"
#include "scheduler/rdbms/ArchiveMount.hpp"
#include "scheduler/rdbms/RetrieveMount.hpp"
#include "scheduler/rdbms/postgres/Enums.hpp"
#include "scheduler/rdbms/postgres/Mounts.hpp"

namespace cta::schedulerdb {

TapeMountDecisionInfo::TapeMountDecisionInfo(RelationalDB& pdb,
                                             const std::string& ownerId,
                                             TapeDrivesCatalogueState* drivesState,
                                             log::LogContext& lc)
    : m_RelationalDB(pdb),
      m_lc(lc),
      m_txn(std::make_unique<schedulerdb::Transaction>(pdb.m_connPool, m_lc)),
      m_ownerId(ownerId),
      m_tapeDrivesState(drivesState) {}

std::unique_ptr<SchedulerDatabase::ArchiveMount>
TapeMountDecisionInfo::createArchiveMount(const cta::SchedulerDatabase::PotentialMount& mount,
                                          const catalogue::TapeForWriting& tape,
                                          const std::string& driveName,
                                          const std::string& logicalLibrary,
                                          const std::string& hostName) {
  // To create the mount, we need to:
  //   Check we actually hold the scheduling lock
  //   Indicate which tape to use

  common::dataStructures::JobQueueType queueType;

  switch (mount.type) {
    case common::dataStructures::MountType::ArchiveForUser:
      queueType = common::dataStructures::JobQueueType::JobsToTransferForUser;
      break;
    case common::dataStructures::MountType::ArchiveForRepack:
      queueType = common::dataStructures::JobQueueType::JobsToTransferForRepack;
      break;
    default:
      throw exception::Exception("In TapeMountDecisionInfo::"
                                 "createArchiveMount(): unexpected mount type.");
  }

  auto privateRet = std::make_unique<schedulerdb::ArchiveMount>(m_RelationalDB, m_ownerId, queueType);

  auto& am = *privateRet;
  // Check we hold the scheduling lock
  if (!m_lockTaken) {
    throw SchedulerDatabase::SchedulingLockNotHeld(
      "In TapeMountDecisionInfo::"
      "createArchiveMount: cannot create mount without holding scheduling lock");
  }

  try {
    // Get the next Mount Id
    auto newMountId = cta::schedulerdb::postgres::MountsRow::getNextMountID(*m_txn);
    am.nbFilesCurrentlyOnTape = tape.lastFSeq;
    // Fill up the mount info
    am.mountInfo.mountType = mount.type;
    am.mountInfo.drive = driveName;
    am.mountInfo.host = hostName;
    am.mountInfo.mountId = newMountId;
    am.mountInfo.tapePool = tape.tapePool;
    am.mountInfo.logicalLibrary = logicalLibrary;
    am.mountInfo.vid = tape.vid;
    // The potential mount's VO, not the tape's: the Scheduler has already resolved it to the
    // default repack VO for an ArchiveForRepack mount (and to the tape pool's VO otherwise) -
    // the same source the retrieve path below and OStoreDB's createArchiveMount use. Taking
    // tape.vo here reported repack archive sessions under the original owner's VO in the drive
    // state and the session logs. Reporting only: the VO drive-limit accounting never reads the
    // stored VO - it re-derives it from the mount type (Scheduler::sortAndGetTapesForMountInfo).
    am.mountInfo.vo = mount.vo;
    // Every production mount reaches this point with a resolved VO: the Scheduler fills it for all
    // potential mounts (the default repack VO for repacking mounts, the tape pool's VO otherwise)
    // and its drive-limit check throws on an unresolved one before any mount is created. An empty
    // VO therefore means a caller bypassed that resolution (direct createArchiveMount() calls in
    // unit tests do); warn rather than throw, so such tests keep working while a future misrouted
    // production path shows up in the logs instead of silently reporting empty VOs.
    if (mount.vo.empty()) {
      // Log through the live container: a temporary ScopedParamContainer pops its params in its
      // destructor at the end of its own statement, so a separate m_lc.log() on the next line
      // would run after tapeVid/tapePool were already removed.
      log::ScopedParamContainer(m_lc)
        .add("tapeVid", tape.vid)
        .add("tapePool", tape.tapePool)
        .log(cta::log::WARNING,
             "In TapeMountDecisionInfo::createArchiveMount(): potential mount carries an empty VO; the drive "
             "state and tape session logs will report an empty VO for this mount.");
    }
    am.mountInfo.mediaType = tape.mediaType;
    am.mountInfo.labelFormat = tape.labelFormat;
    am.mountInfo.vendor = tape.vendor;
    am.mountInfo.capacityInBytes = tape.capacityInBytes;
    am.mountInfo.encryptionKeyName = tape.encryptionKeyName;
    am.mountInfo.priority = mount.priority;
    am.setIsRepack(m_lc);

    // Write the pending mount to the catalogue drive state BEFORE releasing the advisory lock.
    // This closes the race window where a concurrent scheduler for the same logical library
    // could see zero next-mounts, compute the VO active-mount count as below the limit, and
    // schedule a second mount — violating readMaxDrives / writeMaxDrives.
    if (auto optDrive = m_RelationalDB.m_catalogue.DriveState()->getTapeDrive(driveName); optDrive.has_value()) {
      auto drive = optDrive.value();
      drive.nextMountType = mount.type;
      drive.nextVid = tape.vid;
      drive.nextTapePool = tape.tapePool;
      // Same reasoning as mountInfo.vo above: the repack-resolved VO, so the drive state
      // (what cta-admin dr ls shows) matches the mount.
      drive.nextVo = mount.vo;
      if (!drive.lastModificationLog.has_value()) {
        drive.lastModificationLog = common::dataStructures::EntryLog("NO_USER", drive.host, ::time(nullptr));
      }
      m_RelationalDB.m_catalogue.DriveState()->updateTapeDriveStatus(drive);
    }

    // release the named lock on the DB,
    // so that other tape servers can query the job summary
    commit();
    // Return the mount session object to the user
    std::unique_ptr<SchedulerDatabase::ArchiveMount> ret(privateRet.release());
    return ret;
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(m_lc).add(semconv::log::exceptionMessage, ex.getMessageValue());
    m_lc.log(cta::log::ERROR,
             "In TapeMountDecisionInfo::createArchiveMount: failed to commit the new archive mount to the "
             "DB and release the named DB lock on the logical library.");
    m_txn->abort();
    m_lockTaken = false;
    throw;
  }
}

std::unique_ptr<SchedulerDatabase::RetrieveMount>
TapeMountDecisionInfo::createRetrieveMount(const cta::SchedulerDatabase::PotentialMount& mount,
                                           const std::string& driveName,
                                           const std::string& logicalLibrary,
                                           const std::string& hostName) {
  auto privateRet = std::make_unique<schedulerdb::RetrieveMount>(m_RelationalDB);
  auto& rm = *privateRet;
  // Check we hold the scheduling lock
  if (!m_lockTaken) {
    throw SchedulerDatabase::SchedulingLockNotHeld(
      "In TapeMountDecisionInfo::"
      "createRetrieveMount: cannot create mount without holding scheduling lock");
  }

  // Get the next Mount Id
  auto newMountId = cta::schedulerdb::postgres::MountsRow::getNextMountID(*m_txn);

  try {
    // Write the pending mount to the catalogue drive state BEFORE releasing the advisory lock.
    // This closes the race window where a concurrent scheduler for the same logical library
    // could see zero next-mounts, compute the VO active-mount count as below the limit, and
    // schedule a second mount — violating readMaxDrives / writeMaxDrives.
    if (auto optDrive = m_RelationalDB.m_catalogue.DriveState()->getTapeDrive(driveName); optDrive.has_value()) {
      auto drive = optDrive.value();
      drive.nextMountType = mount.type;
      drive.nextVid = mount.vid;
      drive.nextTapePool = mount.tapePool;
      drive.nextVo = mount.vo;
      if (!drive.lastModificationLog.has_value()) {
        drive.lastModificationLog = common::dataStructures::EntryLog("NO_USER", drive.host, ::time(nullptr));
      }
      m_RelationalDB.m_catalogue.DriveState()->updateTapeDriveStatus(drive);
    }
    commit();
  } catch (exception::Exception& ex) {
    m_lc.log(cta::log::ERROR,
             "In TapeMountDecisionInfo::createRetrieveMount: failed to commit the new retrieve mount to "
             "the DB and release the named DB lock on the logical library."
               + ex.getMessageValue());
    m_txn->abort();
    m_lockTaken = false;
    throw;
  }
  // Fill up the mount info
  rm.mountInfo.vid = mount.vid;
  rm.mountInfo.vo = mount.vo;
  rm.mountInfo.mediaType = mount.mediaType;
  rm.mountInfo.labelFormat = mount.labelFormat.value_or(cta::common::dataStructures::Label::Format::CTA);
  rm.mountInfo.vendor = mount.vendor;
  rm.mountInfo.capacityInBytes = mount.capacityInBytes;
  rm.mountInfo.activity = mount.activity;
  rm.mountInfo.tapePool = mount.tapePool;
  rm.mountInfo.encryptionKeyName = mount.encryptionKeyName;
  rm.mountInfo.mountId = newMountId;
  rm.mountInfo.drive = driveName;
  rm.mountInfo.logicalLibrary = logicalLibrary;
  rm.mountInfo.host = hostName;
  rm.mountInfo.tapePool = mount.tapePool;
  rm.mountInfo.logicalLibrary = logicalLibrary;
  rm.mountInfo.vendor = mount.vendor;
  rm.mountInfo.capacityInBytes = mount.capacityInBytes;
  rm.mountInfo.activity = mount.activity;
  rm.mountInfo.encryptionKeyName = mount.encryptionKeyName;
  rm.mountInfo.priority = mount.priority;

  // check if isRepack mount
  auto defaultRepackVO = m_RelationalDB.getDefaultRepackVo();
  std::string defaultRepackVoName = "";
  if (defaultRepackVO.has_value()) {
    defaultRepackVoName = defaultRepackVO->name;
  }
  rm.setIsRepack(defaultRepackVoName, m_lc);

  // Return the mount session object to the user
  std::unique_ptr<SchedulerDatabase::RetrieveMount> ret(privateRet.release());
  return ret;
}

void TapeMountDecisionInfo::lock(std::string_view logicalLibraryName) {
  m_txn->takeNamedLock(logicalLibraryName);
  m_lockTaken = true;
}

void TapeMountDecisionInfo::commit() {
  m_txn->commit();
  m_lockTaken = false;
}

}  // namespace cta::schedulerdb
