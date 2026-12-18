/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "rdbms/StmtPool.hpp"
#include "scheduler/rdbms/RelationalDBTestFixture.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <list>
#include <memory>
#include <string>
#include <thread>
#include <utility>

// Fixture and helpers live in RelationalDBTestFixture.hpp/.cpp; see there for how the suite splits
// across files. This file carries the suite's single INSTANTIATE_TEST_CASE_P.

namespace unitTests {

TEST_P(RelationalDBTest, queueAndGetArchiveJobs) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  cta::SchedulerDatabase& db = getDb();

  // Insert jobs into two different tape pools with one matching job and one non-matching job to verify that filtering works
  queueArchiveJob(db, lc, 111, "tapePoolA", "A", 1000);
  queueArchiveJob(db, lc, 222, "tapePoolB", "B", 2000);

  // Filter by tapePoolA
  // This should return only the job in tapePoolA
  const auto jobs = db.getArchiveJobs(std::string("tapePoolA"));
  ASSERT_EQ(1u, jobs.size());

  // Verify returned job is really the tapePoolA and its fields are filled correctly
  const auto& job = jobs.front();
  ASSERT_EQ("tapePoolA", job.tapePool);
  ASSERT_EQ(111u, job.archiveFileID);
  ASSERT_EQ(1u, job.copyNumber);
  ASSERT_EQ(1000u, job.request.creationLog.time);
  ASSERT_EQ("diskFile-A", job.request.diskFileID);
  ASSERT_EQ("/path/A", job.request.diskFileInfo.path);
  ASSERT_EQ(DISK_FILE_OWNER_UID, job.request.diskFileInfo.owner_uid);
  ASSERT_EQ(DISK_FILE_GID, job.request.diskFileInfo.gid);
  ASSERT_EQ(1111u, job.request.fileSize);
  ASSERT_EQ("storageClass", job.request.storageClass);
  ASSERT_EQ("root:/path/A", job.request.srcURL);
  ASSERT_EQ("user", job.request.requester.name);
  ASSERT_EQ("group", job.request.requester.group);
}

TEST_P(RelationalDBTest, queueAndGetRetrieveJobs) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  cta::SchedulerDatabase& db = getDb();

  // Insert jobs on two different VIDs
  // Queue one job on vidA and one on vidB to verify filtering works
  queueRetrieveJob(db, lc, 333, "vidA", "A", 3000);
  queueRetrieveJob(db, lc, 444, "vidB", "B", 4000);

  // Filter by vidA
  // This should return only the retrieve job on vidA
  const auto jobs = db.getPendingRetrieveJobs(std::string("vidA"));
  ASSERT_EQ(1u, jobs.size());

  // Verify the returned job is the vidA job and its fields are filled correctly
  const auto& job = jobs.front();
  ASSERT_EQ(333u, job.request.archiveFileID);
  ASSERT_EQ(3000u, job.request.creationLog.time);
  ASSERT_EQ("root://disk/A?oss.asize=4333", job.request.dstURL);
  ASSERT_EQ("/retrieve/A", job.request.diskFileInfo.path);
  ASSERT_EQ(DISK_FILE_OWNER_UID, job.request.diskFileInfo.owner_uid);
  ASSERT_EQ(DISK_FILE_GID, job.request.diskFileInfo.gid);
  ASSERT_EQ(4333u, job.fileSize);
  ASSERT_EQ("diskInstance", job.diskInstance);
  ASSERT_EQ(s_storageClassName, job.storageClass);
  ASSERT_EQ("diskFile-A", job.diskFileId);
  ASSERT_EQ(1u, job.tapeCopies.size());
  ASSERT_TRUE(job.tapeCopies.find("vidA") != job.tapeCopies.end());
  ASSERT_EQ(1u, job.tapeCopies.at("vidA").first);
}

TEST_P(RelationalDBTest, retrieveCreationTimeStaysUnchangedAfterPopAndRequeue) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr time_t creationTime = 3000;
  queueRetrieveJob(db, lc, 333, "vidA", "A", creationTime);
  db.waitSubthreadsComplete();

  auto checkActiveCreationTime = [&]() {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT CREATION_TIME FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();

    ASSERT_TRUE(rset.next());
    ASSERT_EQ(static_cast<uint64_t>(creationTime), rset.columnUint64("CREATION_TIME"));
    ASSERT_FALSE(rset.next());
  };

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "library", "host");

  auto jobs = mount->getNextJobBatch(1, 10000, lc);
  ASSERT_EQ(1u, jobs.size());
  ASSERT_EQ(creationTime, jobs.front()->retrieveRequest.creationLog.time);
  ASSERT_NO_FATAL_FAILURE(checkActiveCreationTime());

  mount->requeueJobBatch(jobs, lc);

  jobs = mount->getNextJobBatch(1, 10000, lc);
  ASSERT_EQ(1u, jobs.size());
  ASSERT_EQ(creationTime, jobs.front()->retrieveRequest.creationLog.time);
  ASSERT_NO_FATAL_FAILURE(checkActiveCreationTime());
}

TEST_P(RelationalDBTest, queueArchiveAndCheckTapePool) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  cta::SchedulerDatabase& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  queueArchiveJob(db, lc, 112, "tapePoolA", "A2", 1001);
  queueArchiveJob(db, lc, 221, "tapePoolB", "B1", 2000);

  // Query all archive jobs
  // This should return jobs grouped by tape pool
  const auto jobs = db.getArchiveJobs();

  ASSERT_EQ(2u, jobs.size());
  ASSERT_EQ(2u, jobs.at("tapePoolA").size());
  ASSERT_EQ(1u, jobs.at("tapePoolB").size());
}

TEST_P(RelationalDBTest, queueRetrieveAndCheckVid) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  cta::SchedulerDatabase& db = getDb();

  queueRetrieveJob(db, lc, 333, "vidA", "A1", 3000);
  queueRetrieveJob(db, lc, 334, "vidA", "A2", 3001);
  queueRetrieveJob(db, lc, 444, "vidB", "B1", 4000);

  // Query all retrieve jobs
  // This should return jobs grouped by VID
  const auto jobs = db.getPendingRetrieveJobs();
  ASSERT_EQ(2u, jobs.size());
  ASSERT_EQ(2u, jobs.at("vidA").size());
  ASSERT_EQ(1u, jobs.at("vidB").size());
}

TEST_P(RelationalDBTest, queueRepack) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  cta::SchedulerDatabase& db = getDb();

  auto mountPolicy = makeMountPolicy(1000);

  cta::SchedulerDatabase::QueueRepackRequest repackRequest("V12345",
                                                           "/repack/buffer",
                                                           cta::common::dataStructures::RepackInfo::Type::MoveOnly,
                                                           mountPolicy,
                                                           false,
                                                           10);

  repackRequest.m_creationLog = {"user", "host", 1000};

  db.queueRepack(repackRequest, lc);

  ASSERT_TRUE(db.repackExists());

  const auto repackInfo = db.getRepackInfo("V12345");

  ASSERT_EQ("V12345", repackInfo.vid);
  ASSERT_EQ("/repack/buffer", repackInfo.repackBufferBaseURL);
  ASSERT_EQ(cta::common::dataStructures::RepackInfo::Type::MoveOnly, repackInfo.type);
  ASSERT_EQ("mountPolicy", repackInfo.mountPolicy);
  ASSERT_EQ(1000u, repackInfo.creationLog.time);
  ASSERT_EQ(10u, repackInfo.maxFilesToSelect);
  ASSERT_FALSE(repackInfo.noRecall);
}

TEST_P(RelationalDBTest, queueRepackInitial) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  cta::SchedulerDatabase& db = getDb();

  auto mountPolicy = makeMountPolicy(1000);

  // Repack request
  cta::SchedulerDatabase::QueueRepackRequest repackRequest("V54321",
                                                           "/repack/buffer2",
                                                           cta::common::dataStructures::RepackInfo::Type::AddCopiesOnly,
                                                           mountPolicy,
                                                           true,
                                                           5);

  repackRequest.m_creationLog = {"user", "host", 2000};

  db.queueRepack(repackRequest, lc);

  // Retrieve the repack info
  const auto repackInfo = db.getRepackInfo("V54321");

  // Verify that a newly queued repack has the correct initial state in the db

  // newly queued repack should be pending
  ASSERT_EQ(cta::common::dataStructures::RepackInfo::Status::Pending, repackInfo.status);
  ASSERT_EQ(cta::common::dataStructures::RepackInfo::Type::AddCopiesOnly, repackInfo.type);
  ASSERT_EQ("mountPolicy", repackInfo.mountPolicy);
  ASSERT_EQ(2000u, repackInfo.creationLog.time);
  ASSERT_EQ(5u, repackInfo.maxFilesToSelect);
  ASSERT_TRUE(repackInfo.noRecall);
  ASSERT_FALSE(repackInfo.isExpandStarted);
  ASSERT_FALSE(repackInfo.isExpandFinished);
  ASSERT_TRUE(repackInfo.destinationInfos.empty());
  // all counters should be zero at initial state
  ASSERT_EQ(0u, repackInfo.retrievedFiles);
  ASSERT_EQ(0u, repackInfo.retrievedBytes);
  ASSERT_EQ(0u, repackInfo.archivedFiles);
  ASSERT_EQ(0u, repackInfo.archivedBytes);
  ASSERT_EQ(0u, repackInfo.failedFilesToRetrieve);
  ASSERT_EQ(0u, repackInfo.failedBytesToRetrieve);
  ASSERT_EQ(0u, repackInfo.failedFilesToArchive);
  ASSERT_EQ(0u, repackInfo.failedBytesToArchive);
}

TEST_P(RelationalDBTest, queueRepackWithStorageClass) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  cta::SchedulerDatabase& db = getDb();
  auto mountPolicy = makeMountPolicy(1000);

  const std::string storageClass = "TestStorageClass";

  cta::SchedulerDatabase::QueueRepackRequest repackRequest("V99999",
                                                           "/repack/buffer",
                                                           cta::common::dataStructures::RepackInfo::Type::MoveOnly,
                                                           mountPolicy,
                                                           false,
                                                           10,
                                                           storageClass);

  repackRequest.m_creationLog = {"user", "host", 1000};

  db.queueRepack(repackRequest, lc);

  const auto repackInfo = db.getRepackInfo("V99999");

  ASSERT_EQ(storageClass, repackInfo.storageClass);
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
                                   uint16_t copyNb = 1,
                                   uint32_t requestJobCount = 1) {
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

TEST_P(RelationalDBTest, deleteExpiredDiskSystemSleepEntries) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  RelationalDB& relationalDb = getDb().getRelationalDB();
  const uint64_t now = static_cast<uint64_t>(cta::utils::getCurrentEpochTime());

  // Insert the fixture rows directly: insertOrUpdateDiskSleepEntry() needs a Transaction taken
  // from the connection pool, which is not exposed outside RelationalDB.
  auto conn = relationalDb.getConn();
  auto insertSleepEntry = [&conn](const std::string& diskSystemName, uint64_t sleepTime, uint64_t lastUpdateTime) {
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO DISK_SYSTEM_SLEEP_TRACKING (DISK_SYSTEM_NAME, SLEEP_TIME, LAST_UPDATE_TIME)
      VALUES (:DISK_SYSTEM_NAME, :SLEEP_TIME, :LAST_UPDATE_TIME)
    )SQL");
    stmt.bindString(":DISK_SYSTEM_NAME", diskSystemName);
    stmt.bindUint64(":SLEEP_TIME", sleepTime);
    stmt.bindUint64(":LAST_UPDATE_TIME", lastUpdateTime);
    stmt.executeNonQuery();
  };

  insertSleepEntry("ds-expired", 10, now - 3600);  // sleep window elapsed an hour ago
  insertSleepEntry("ds-active", 3600, now);        // still sleeping

  // Only the expired entry should be removed
  ASSERT_EQ(1u, relationalDb.deleteExpiredDiskSystemSleepEntries(lc));

  const auto activeEntries = relationalDb.getDiskSystemSleepActiveEntries(conn);
  ASSERT_EQ(1u, activeEntries.size());
  ASSERT_TRUE(activeEntries.find("ds-active") != activeEntries.end());
  ASSERT_TRUE(activeEntries.find("ds-expired") == activeEntries.end());

  // A second run finds nothing left to remove
  ASSERT_EQ(0u, relationalDb.deleteExpiredDiskSystemSleepEntries(lc));
}

// Regression test: createRetrieveMount() must write nextMountType to the catalogue
// BEFORE releasing the per-library advisory lock, so that a concurrent scheduler
// reading drive state while the lock is held sees the mount as pending and cannot
// over-schedule beyond the VO readMaxDrives limit.
TEST_P(RelationalDBTest, createRetrieveMountSetsNextMountTypeBeforeLockRelease) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  queueRetrieveJob(getDb(), lc, 333, "vidA", "A", 3000);
  getDb().waitSubthreadsComplete();

  auto mountInfo = getDb().getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  const auto& potentialMount = mountInfo->potentialMounts.front();
  ASSERT_EQ(common::dataStructures::MountType::Retrieve, potentialMount.type);
  ASSERT_EQ("vidA", potentialMount.vid);

  mountInfo->createRetrieveMount(potentialMount, "drive", "library", "host");

  // After createRetrieveMount() the catalogue drive state must already reflect the
  // pending mount — this is the invariant that closes the VO-limit race window.
  auto& catalogue = getDb().getCatalogue();
  const auto optDrive = catalogue.DriveState()->getTapeDrive("drive");
  ASSERT_TRUE(optDrive.has_value());
  ASSERT_EQ(common::dataStructures::MountType::Retrieve, optDrive->nextMountType);
  ASSERT_EQ("vidA", optDrive->nextVid.value_or(""));
}

// Regression test: createArchiveMount() must write nextMountType to the catalogue
// BEFORE releasing the per-library advisory lock (symmetric to the retrieve case).
TEST_P(RelationalDBTest, createArchiveMountSetsNextMountTypeBeforeLockRelease) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  queueArchiveJob(getDb(), lc, 111, "tapePoolA", "A", 1000);
  getDb().waitSubthreadsComplete();

  auto mountInfo = getDb().getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  const auto& potentialMount = mountInfo->potentialMounts.front();
  ASSERT_EQ(common::dataStructures::MountType::ArchiveForUser, potentialMount.type);
  ASSERT_EQ("tapePoolA", potentialMount.tapePool);

  catalogue::TapeForWriting tape;
  tape.vid = "vidB";
  tape.tapePool = potentialMount.tapePool;
  tape.vo = "vo";
  tape.mediaType = "T10k";
  tape.vendor = "Oracle";
  tape.capacityInBytes = 1'000'000'000ULL;
  tape.labelFormat = common::dataStructures::Label::Format::CTA;

  mountInfo->createArchiveMount(potentialMount, tape, "drive", "library", "host");

  // After createArchiveMount() the catalogue drive state must already reflect the
  // pending mount — this is the invariant that closes the VO-limit race window.
  auto& catalogue = getDb().getCatalogue();
  const auto optDrive = catalogue.DriveState()->getTapeDrive("drive");
  ASSERT_TRUE(optDrive.has_value());
  ASSERT_EQ(common::dataStructures::MountType::ArchiveForUser, optDrive->nextMountType);
  ASSERT_EQ("vidB", optDrive->nextVid.value_or(""));
}

// Regression test (#1814): createArchiveMount() must take the mount's VO from the potential
// mount, where the Scheduler has already resolved an ArchiveForRepack mount to the default repack
// VO, not from the tape (whose VO is the pool's original owner). Taking the tape's VO reported
// repack archive sessions under the owner's VO in the drive state (cta-admin dr ls) and the
// tape-session logs, while repack retrieves correctly reported the repack VO - the asymmetry this
// pins. Reporting only: the VO drive-limit accounting re-derives the VO from the mount type and
// was never affected. OStoreDB's createArchiveMount has always used the potential mount's VO.
TEST_P(RelationalDBTest, createArchiveMountTakesVoFromThePotentialMountNotTheTape) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  queueArchiveJob(getDb(), lc, 112, "tapePoolVo", "VO", 1000);
  getDb().waitSubthreadsComplete();

  auto mountInfo = getDb().getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  // The Scheduler resolves the potential mount's VO (sortAndGetTapesForMountInfo) before creating
  // the mount; for a repack archive mount that resolution is the default repack VO. Model exactly
  // that: the potential mount carries the resolved VO, the tape still carries the owner's.
  auto potentialMount = mountInfo->potentialMounts.front();
  potentialMount.vo = "REPACK";

  catalogue::TapeForWriting tape;
  tape.vid = "vidVO";
  tape.tapePool = potentialMount.tapePool;
  tape.vo = "ALICE";
  tape.mediaType = "T10k";
  tape.vendor = "Oracle";
  tape.capacityInBytes = 1'000'000'000ULL;
  tape.labelFormat = common::dataStructures::Label::Format::CTA;

  auto mount = mountInfo->createArchiveMount(potentialMount, tape, "drive", "library", "host");
  ASSERT_NE(nullptr, mount);
  EXPECT_EQ("REPACK", mount->mountInfo.vo);

  // The drive state the mount pre-announced must carry the same resolved VO: it is what
  // cta-admin dr ls shows.
  auto& catalogue = getDb().getCatalogue();
  const auto optDrive = catalogue.DriveState()->getTapeDrive("drive");
  ASSERT_TRUE(optDrive.has_value());
  EXPECT_EQ("REPACK", optDrive->nextVo.value_or(""));
}

// The user-archive side of the VO contract (#1814): for an ArchiveForUser mount the Scheduler
// resolves the potential mount's VO to the tape pool's VO (Scheduler::sortAndGetTapesForMountInfo),
// and createArchiveMount() must carry exactly that onto the mount and the pre-announced drive
// state - guarding this flavour the way createArchiveMountTakesVoFromThePotentialMountNotTheTape
// guards the repack flavour, so a future change branching per mount type is caught on both sides.
TEST_P(RelationalDBTest, createArchiveMountCarriesThePoolVoForUserArchives) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);

  queueArchiveJob(getDb(), lc, 113, "tapePoolUserVo", "UV", 1000);
  getDb().waitSubthreadsComplete();

  auto mountInfo = getDb().getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  auto potentialMount = mountInfo->potentialMounts.front();
  ASSERT_EQ(common::dataStructures::MountType::ArchiveForUser, potentialMount.type);
  // Model the Scheduler's non-repack resolution: the pool's VO on the potential mount. The tape
  // carries a different value so the test fails if the mount ever reads the tape's VO again.
  potentialMount.vo = "userPoolVo";

  catalogue::TapeForWriting tape;
  tape.vid = "vidUV";
  tape.tapePool = potentialMount.tapePool;
  tape.vo = "someOtherVo";
  tape.mediaType = "T10k";
  tape.vendor = "Oracle";
  tape.capacityInBytes = 1'000'000'000ULL;
  tape.labelFormat = common::dataStructures::Label::Format::CTA;

  auto mount = mountInfo->createArchiveMount(potentialMount, tape, "drive", "library", "host");
  ASSERT_NE(nullptr, mount);
  EXPECT_EQ("userPoolVo", mount->mountInfo.vo);

  auto& catalogue = getDb().getCatalogue();
  const auto optDrive = catalogue.DriveState()->getTapeDrive("drive");
  ASSERT_TRUE(optDrive.has_value());
  EXPECT_EQ("userPoolVo", optDrive->nextVo.value_or(""));
}

// Regression test: a mount busy reporting an already-fetched batch must not look inactive to
// the dead-mount reclaim routine for not having fetched new work recently -
// refreshMountLivenessHeartbeat() must also run on report, not just on fetch. Before the fix,
// the window between a file being written and the report's commit let the reclaim routine
// grab and re-queue the job, causing a duplicate re-transfer.
TEST_P(RelationalDBTest, archiveMountHeartbeatRefreshedOnReportNotJustFetch) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string tapePool = "heartbeatTapePool";
  queueArchiveJob(db, lc, 991000, tapePool, "HB", 1000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  const auto& potentialMount = mountInfo->potentialMounts.front();
  ASSERT_EQ(common::dataStructures::MountType::ArchiveForUser, potentialMount.type);

  catalogue::TapeForWriting tape;
  tape.vid = "V-HEARTBEAT";
  tape.tapePool = tapePool;
  tape.vo = "vo";
  tape.mediaType = "T10k";
  tape.vendor = "Oracle";
  tape.capacityInBytes = 1'000'000'000ULL;
  tape.labelFormat = common::dataStructures::Label::Format::CTA;

  auto mount = mountInfo->createArchiveMount(potentialMount, tape, "drive", "library", "host");
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());
  const uint64_t mountId = mount->getMountInfo().mountId;

  // refreshMountLivenessHeartbeat() self-throttles to one DB round-trip per 5s, tracked by an
  // in-process atomic on the mount object (m_lastHeartbeatRefreshEpoch) - not by reading the DB
  // row back. Faking staleness by writing MOUNT_QUEUE_LAST_FETCH directly would leave that
  // atomic still "fresh", so the report call below would skip its own round-trip as a no-op and
  // never actually refresh the row - wait out the real window instead, exactly as a mount that
  // spent a long time writing/reporting since its last fetch would.
  std::this_thread::sleep_for(std::chrono::seconds(6));

  // Sanity check: 6s since the only heartbeat (the fetch above) already exceeds this 3s
  // gc_delay, so without a report-time refresh this mount is already a dead-mount candidate.
  {
    auto deadBefore = db.getRelationalDB().getDeadMounts(3, lc);
    ASSERT_NE(deadBefore.archiveActive.end(),
              std::find(deadBefore.archiveActive.begin(), deadBefore.archiveActive.end(), mountId));
  }

  // The report call must refresh the heartbeat too, independently of fetch cadence.
  mount->setJobBatchTransferred(jobs, lc);

  {
    auto deadAfter = db.getRelationalDB().getDeadMounts(3, lc);
    ASSERT_EQ(deadAfter.archiveActive.end(),
              std::find(deadAfter.archiveActive.begin(), deadAfter.archiveActive.end(), mountId));
  }
}

// Regression for the bounded prepared-statement cache (rdbms::StmtPool::MAX_NB_CACHED_STMTS) on a
// REAL PostgreSQL connection. Churning one more distinct SQL text than the cap INSIDE an open
// transaction triggers the cache flush mid-transaction; the destroyed wrappers must only defer
// their server-side DEALLOCATEs (PostgresConn::deferDeallocateStmt()), or the flush would run
// synchronous commands inside the caller's transaction - a failure there aborts the whole
// transaction, which is how the original inline deallocation broke the retrieve failure-reporting
// chain in the system tests. Pins that the surrounding transaction still commits its work, and
// that the deferred server-side statements are really released at the commit.
TEST_P(RelationalDBTest, statementCacheFlushInsideATransactionIsDeferredAndHarmless) {
  using namespace cta;

  auto& db = getDb();

  auto conn = db.getRelationalDB().getConn();
  const auto countPrepared = [&conn]() {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM PG_PREPARED_STATEMENTS");
    auto rset = stmt.executeQuery();
    rset.next();
    return rset.columnUint64("CNT");
  };

  conn.executeNonQuery("BEGIN");
  conn.executeNonQuery("CREATE TABLE STMT_CACHE_FLUSH_TEST(ID BIGINT)");
  // One more distinct SQL text than the cap: the flush fires inside this transaction.
  for (uint64_t i = 0; i <= rdbms::StmtPool::MAX_NB_CACHED_STMTS; i++) {
    auto stmt = conn.createStmt("INSERT INTO STMT_CACHE_FLUSH_TEST(ID) VALUES (" + std::to_string(i) + ")");
    stmt.executeNonQuery();
  }
  // The flush deferred its DEALLOCATEs, so the server still holds the churned statements and -
  // crucially - the transaction is still healthy enough to run them and commit.
  const uint64_t preparedBeforeCommit = countPrepared();
  EXPECT_GT(preparedBeforeCommit, rdbms::StmtPool::MAX_NB_CACHED_STMTS);
  conn.commit();

  // Every row made it: the mid-transaction flush aborted nothing.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM STMT_CACHE_FLUSH_TEST");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(rdbms::StmtPool::MAX_NB_CACHED_STMTS + 1, rset.columnUint64("CNT"));
  }
  // The commit was the safe point: the deferred server-side statements are gone, only the small
  // live set remains.
  EXPECT_LT(countPrepared(), rdbms::StmtPool::MAX_NB_CACHED_STMTS / 2);

  conn.executeNonQuery("DROP TABLE STMT_CACHE_FLUSH_TEST");
}

static cta::RelationalDBTestFactory RelationalDBTestFactoryStatic;
INSTANTIATE_TEST_CASE_P(RelationalDBTest,
                        RelationalDBTest,
                        ::testing::Values(RelationalDBTestParams(&RelationalDBTestFactoryStatic)));

}  // namespace unitTests
