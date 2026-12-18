/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/RelationalDBTestFixture.hpp"

#include "common/log/DummyLogger.hpp"
#include "common/log/StdoutLogger.hpp"
#include "rdbms/Conn.hpp"
#include "scheduler/SchedulerDatabase.hpp"

namespace unitTests {

cta::common::dataStructures::MountPolicy makeMountPolicy(time_t t) {
  cta::common::dataStructures::MountPolicy mountPolicy;
  mountPolicy.name = "mountPolicy";
  mountPolicy.archivePriority = 1;
  mountPolicy.archiveMinRequestAge = 0;
  mountPolicy.retrievePriority = 1;
  mountPolicy.retrieveMinRequestAge = 0;
  mountPolicy.creationLog = {"u", "h", t};
  mountPolicy.lastModificationLog = {"u", "h", t};
  mountPolicy.comment = "comment";
  return mountPolicy;
}

std::unique_ptr<cta::log::Logger> makeLogger() {
#ifdef STDOUT_LOGGING
  return std::make_unique<cta::log::StdoutLogger>("dummy", "unitTest");
#else
  return std::make_unique<cta::log::DummyLogger>("dummy", "unitTest");
#endif
}

uint64_t getRepackRequestId(cta::RelationalDB& relationalDb, const std::string& vid) {
  auto conn = relationalDb.getConn();
  auto stmt = conn.createStmt("SELECT REPACK_REQUEST_ID FROM REPACK_REQUEST_TRACKING WHERE VID = :VID");
  stmt.bindString(":VID", vid);
  auto rset = stmt.executeQuery();
  if (!rset.next()) {
    throw cta::exception::Exception("In getRepackRequestId(): no REPACK_REQUEST_TRACKING row for VID " + vid);
  }
  return rset.columnUint64("REPACK_REQUEST_ID");
}

void queueArchiveJob(cta::SchedulerDatabase& db,
                     cta::log::LogContext& lc,
                     uint64_t fileId,
                     const std::string& tapePool,
                     const std::string& suffix,
                     time_t creationTime) {
  cta::common::dataStructures::ArchiveRequest ar;
  cta::common::dataStructures::ArchiveFileQueueCriteriaAndFileId afqc;

  afqc.copyToPoolMap.insert({1, tapePool});
  afqc.fileId = fileId;
  afqc.mountPolicy = makeMountPolicy(creationTime);

  ar.archiveReportURL = "test://archive-report-url";
  ar.archiveErrorReportURL = "test://error-report-url";
  ar.creationLog = {"user", "host", creationTime};
  ar.diskFileID = "diskFile-" + suffix;
  ar.diskFileInfo.path = "/path/" + suffix;
  ar.diskFileInfo.owner_uid = DISK_FILE_OWNER_UID;
  ar.diskFileInfo.gid = DISK_FILE_GID;
  ar.fileSize = 1000 + fileId;
  ar.requester = {"user", "group"};
  ar.srcURL = "root:/path/" + suffix;
  ar.storageClass = "storageClass";

  db.queueArchive("eosInstance", ar, afqc, lc);
}

void queueRetrieveJob(cta::SchedulerDatabase& db,
                      cta::log::LogContext& lc,
                      uint64_t archiveFileId,
                      const std::string& vid,
                      const std::string& suffix,
                      time_t creationTime) {
  cta::common::dataStructures::RetrieveRequest rr;
  cta::common::dataStructures::RetrieveFileQueueCriteria rfqc;

  rfqc.mountPolicy = makeMountPolicy(creationTime);

  rfqc.archiveFile.archiveFileID = archiveFileId;
  rfqc.archiveFile.fileSize = 4000 + archiveFileId;
  rfqc.archiveFile.storageClass = s_storageClassName;
  rfqc.archiveFile.diskInstance = "diskInstance";
  rfqc.archiveFile.diskFileId = "diskFile-" + suffix;
  rfqc.archiveFile.diskFileInfo.path = "/retrieve/" + suffix;
  rfqc.archiveFile.diskFileInfo.owner_uid = DISK_FILE_OWNER_UID;
  rfqc.archiveFile.diskFileInfo.gid = DISK_FILE_GID;

  rfqc.archiveFile.tapeFiles.emplace_back();
  rfqc.archiveFile.tapeFiles.back().fSeq = archiveFileId;
  rfqc.archiveFile.tapeFiles.back().vid = vid;
  rfqc.archiveFile.tapeFiles.back().copyNb = 1;
  rfqc.archiveFile.tapeFiles.back().fileSize = 4000 + archiveFileId;

  rr.archiveFileID = archiveFileId;
  rr.creationLog = {"user", "host", creationTime};
  rr.diskFileInfo.path = "/retrieve/" + suffix;
  rr.requester = {"user", "group"};
  rr.dstURL = "root://disk/" + suffix;
  rr.errorReportURL = "test://retrieve-error-report-url";

  db.queueRetrieve(rr, rfqc, "ds-A", lc);
}

void queueMultiCopyArchiveJob(cta::SchedulerDatabase& db,
                              cta::log::LogContext& lc,
                              uint64_t fileId,
                              const std::string& tapePool,
                              const std::string& suffix,
                              time_t creationTime) {
  cta::common::dataStructures::ArchiveRequest ar;
  cta::common::dataStructures::ArchiveFileQueueCriteriaAndFileId afqc;

  // Two copies to the same tape pool so both land in the same pending queue
  afqc.copyToPoolMap.insert({1, tapePool});
  afqc.copyToPoolMap.insert({2, tapePool});
  afqc.fileId = fileId;
  afqc.mountPolicy = makeMountPolicy(creationTime);

  ar.archiveReportURL = "test://archive-report-url";
  ar.archiveErrorReportURL = "test://error-report-url";
  ar.creationLog = {"user", "host", creationTime};
  ar.diskFileID = "diskFile-" + suffix;
  ar.diskFileInfo.path = "/path/" + suffix;
  ar.diskFileInfo.owner_uid = DISK_FILE_OWNER_UID;
  ar.diskFileInfo.gid = DISK_FILE_GID;
  // Fixed small size: tests dispatch BOTH copies in one getNextJobBatch() whose byte budget must
  // not depend on the file id (1000 + fileId overflowed a 1 MB budget for large test file ids).
  ar.fileSize = 1000;
  ar.requester = {"user", "group"};
  ar.srcURL = "root:/path/" + suffix;
  ar.storageClass = "storageClass";

  db.queueArchive("eosInstance", ar, afqc, lc);
}

void queueTripleCopyArchiveJob(cta::SchedulerDatabase& db,
                               cta::log::LogContext& lc,
                               uint64_t fileId,
                               const std::string& tapePool,
                               const std::string& suffix,
                               time_t creationTime) {
  cta::common::dataStructures::ArchiveRequest ar;
  cta::common::dataStructures::ArchiveFileQueueCriteriaAndFileId afqc;

  afqc.copyToPoolMap.insert({1, tapePool});
  afqc.copyToPoolMap.insert({2, tapePool});
  afqc.copyToPoolMap.insert({3, tapePool});
  afqc.fileId = fileId;
  afqc.mountPolicy = makeMountPolicy(creationTime);

  ar.archiveReportURL = "test://archive-report-url";
  ar.archiveErrorReportURL = "test://error-report-url";
  ar.creationLog = {"user", "host", creationTime};
  ar.diskFileID = "diskFile-" + suffix;
  ar.diskFileInfo.path = "/path/" + suffix;
  ar.diskFileInfo.owner_uid = DISK_FILE_OWNER_UID;
  ar.diskFileInfo.gid = DISK_FILE_GID;
  // Fixed small size: tests dispatch BOTH copies in one getNextJobBatch() whose byte budget must
  // not depend on the file id (1000 + fileId overflowed a 1 MB budget for large test file ids).
  ar.fileSize = 1000;
  ar.requester = {"user", "group"};
  ar.srcURL = "root:/path/" + suffix;
  ar.storageClass = "storageClass";

  db.queueArchive("eosInstance", ar, afqc, lc);
}

uint64_t queueRepackAndGetId(cta::RelationalDBTestWrapper& db,
                             cta::log::LogContext& lc,
                             const std::string& vid,
                             cta::common::dataStructures::RepackInfo::Type type,
                             const cta::common::dataStructures::MountPolicy& mountPolicy) {
  cta::SchedulerDatabase::QueueRepackRequest repackRequest(vid, "/repack/buffer", type, mountPolicy, false, 10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  return getRepackRequestId(db.getRelationalDB(), vid);
}

// Inserts a fixture row directly into REPACK_ARCHIVE_PENDING_QUEUE: driving a repack archive
// job to this point through the scheduler would need a full tape session (see the retrieve
// equivalent above). Only VID/DRIVE/HOST/MOUNT_TYPE/LOGICAL_LIBRARY/MOUNT_ID are omitted: those
// are always overwritten from the mount's own info by moveJobsToDbActiveQueue() when the job is
// dispatched, never carried over from PENDING.
void insertRepackArchivePendingJob(cta::rdbms::Conn& conn,
                                   uint64_t repackRequestId,
                                   uint64_t archiveFileId,
                                   const std::string& tapePool,
                                   uint64_t sizeInBytes,
                                   uint16_t totalRetries,
                                   uint16_t maxTotalRetries,
                                   uint16_t totalReportRetries,
                                   uint16_t maxReportRetries,
                                   uint16_t copyNb,
                                   uint32_t requestJobCount) {
  auto stmt = conn.createStmt(R"SQL(
    INSERT INTO REPACK_ARCHIVE_PENDING_QUEUE (
      REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
      PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
      CHECKSUMBLOB, CREATION_TIME, DISK_INSTANCE, DISK_FILE_ID, DISK_FILE_OWNER_UID, DISK_FILE_GID,
      DISK_FILE_PATH, ARCHIVE_REPORT_URL, ARCHIVE_ERROR_REPORT_URL, REQUESTER_NAME, REQUESTER_GROUP,
      SRC_URL, STORAGE_CLASS, RETRIES_WITHIN_MOUNT, MAX_RETRIES_WITHIN_MOUNT, TOTAL_RETRIES,
      LAST_MOUNT_WITH_FAILURE, MAX_TOTAL_RETRIES, TOTAL_REPORT_RETRIES, MAX_REPORT_RETRIES
    ) VALUES (
      :REPACK_REQUEST_ID, :ARCHIVE_REQUEST_ID, :REQUEST_JOB_COUNT, :STATUS, :TAPE_POOL, 'mountPolicy',
      1, 0, :ARCHIVE_FILE_ID, :SIZE_IN_BYTES, :COPY_NB, :START_TIME,
      :CHECKSUMBLOB, :CREATION_TIME, 'diskInstance', :DISK_FILE_ID, 9751, 9752,
      '/repack/path', 'test://archive-report-url', 'test://error-report-url', 'user', 'group',
      :SRC_URL, 'storageClass', 0, :MAX_RETRIES_WITHIN_MOUNT, :TOTAL_RETRIES,
      0, :MAX_TOTAL_RETRIES, :TOTAL_REPORT_RETRIES, :MAX_REPORT_RETRIES
    )
  )SQL");
  stmt.bindUint64(":REPACK_REQUEST_ID", repackRequestId);
  // No FK on ARCHIVE_REQUEST_ID in this queue: reusing archiveFileId keeps the fixture simple.
  stmt.bindUint64(":ARCHIVE_REQUEST_ID", archiveFileId);
  stmt.bindUint32(":REQUEST_JOB_COUNT", requestJobCount);
  stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
  stmt.bindString(":TAPE_POOL", tapePool);
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  stmt.bindUint64(":SIZE_IN_BYTES", sizeInBytes);
  stmt.bindUint16(":COPY_NB", copyNb);
  stmt.bindUint64(":START_TIME", static_cast<uint64_t>(cta::utils::getCurrentEpochTime()));
  stmt.bindBlob(":CHECKSUMBLOB", cta::checksum::ChecksumBlob().serialize());
  stmt.bindUint64(":CREATION_TIME", static_cast<uint64_t>(cta::utils::getCurrentEpochTime()));
  stmt.bindString(":DISK_FILE_ID", "diskFile-" + std::to_string(archiveFileId));
  stmt.bindString(":SRC_URL", "root://disk/repack-" + std::to_string(archiveFileId));
  stmt.bindUint16(":MAX_RETRIES_WITHIN_MOUNT", maxTotalRetries);
  stmt.bindUint16(":TOTAL_RETRIES", totalRetries);
  stmt.bindUint16(":MAX_TOTAL_RETRIES", maxTotalRetries);
  stmt.bindUint16(":TOTAL_REPORT_RETRIES", totalReportRetries);
  stmt.bindUint16(":MAX_REPORT_RETRIES", maxReportRetries);
  stmt.executeNonQuery();
}

// Finds the ArchiveForRepack potential mount for tapePool (requires a matching row already
// queued, e.g. via insertRepackArchivePendingJob()) and creates a real repack archive mount on
// destVid, exactly as a tape server would, so the job objects returned by its getNextJobBatch()
// have isRepack set the same way production does (ArchiveMount::setIsRepack() ->
// ArchiveRdbJob::initialize()), not hand-constructed.
std::unique_ptr<cta::SchedulerDatabase::ArchiveMount> createRepackArchiveMount(cta::SchedulerDatabase& db,
                                                                               cta::log::LogContext& lc,
                                                                               const std::string& tapePool,
                                                                               const std::string& destVid) {
  using namespace cta;
  auto mountInfo = db.getMountInfo(lc);
  const SchedulerDatabase::PotentialMount* repackMount = nullptr;
  for (const auto& pm : mountInfo->potentialMounts) {
    if (pm.type == common::dataStructures::MountType::ArchiveForRepack && pm.tapePool == tapePool) {
      repackMount = &pm;
      break;
    }
  }
  if (repackMount == nullptr) {
    throw cta::exception::Exception(
      "In createRepackArchiveMount(): no ArchiveForRepack potential mount found for tapePool " + tapePool);
  }

  catalogue::TapeForWriting tape;
  tape.vid = destVid;
  tape.tapePool = tapePool;
  tape.vo = "vo";
  tape.mediaType = "T10k";
  tape.vendor = "Oracle";
  tape.capacityInBytes = 1'000'000'000ULL;
  tape.labelFormat = common::dataStructures::Label::Format::CTA;

  return mountInfo->createArchiveMount(*repackMount, tape, "drive", "library", "host");
}

}  // namespace unitTests
