/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/RelationalDB.hpp"

#include "catalogue/TapeForWriting.hpp"
#include "catalogue/dummy/DummyCatalogue.hpp"
#include "common/checksum/ChecksumBlob.hpp"
#include "common/exception/Exception.hpp"
#include "common/log/Logger.hpp"
#include "common/log/StringLogger.hpp"
#include "common/utils/utils.hpp"
#include "rdbms/StmtPool.hpp"
#include "scheduler/RetrieveMount.hpp"
#include "scheduler/rdbms/RelationalDBTest.hpp"
#include "scheduler/rdbms/RelationalDBTestFactory.hpp"
#include "scheduler/rdbms/postgres/Enums.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <list>
#include <memory>
#include <string>
#include <thread>
#include <utility>

namespace unitTests {

const uint32_t DISK_FILE_OWNER_UID = 9751;
const uint32_t DISK_FILE_GID = 9752;
const std::string s_storageClassName = "TestStorageClass";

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

/**
 * This structure is used to parameterize RelationalDB database tests.
 */
struct RelationalDBTestParams {
  cta::SchedulerDatabaseFactory& dbFactory;

  explicit RelationalDBTestParams(cta::SchedulerDatabaseFactory* dbFactory) : dbFactory(*dbFactory) {}
};  // struct RelationalDBTestParams

/**
 * The RelationalDB database test is a parameterized test.  It takes an
 * RelationalDB database factory as a parameter.
 */
class RelationalDBTest : public ::testing::TestWithParam<RelationalDBTestParams> {
public:
  RelationalDBTest() noexcept {}

  class FailedToGetDatabase : public std::exception {
  public:
    const char* what() const noexcept { return "Failed to get scheduler database"; }
  };

  virtual void SetUp() {
    // We do a deep reference to the member as the C++ compiler requires the function to be
    // already defined if called implicitly.
    const auto& factory = GetParam().dbFactory;
    m_catalogue = std::make_unique<cta::catalogue::DummyCatalogue>();
    // Get the PostgresSched DB from the factory.
    auto psdb = factory.create(m_catalogue);
    // Make sure the type of the SchedulerDatabase is correct (it should be an RelationalDBTestWrapper).
    dynamic_cast<cta::RelationalDBTestWrapper*>(psdb.get());
    // We know the cast will not fail, so we can safely do it (otherwise we could leak memory).
    m_db.reset(dynamic_cast<cta::RelationalDBTestWrapper*>(psdb.release()));
  }

  virtual void TearDown() {
    m_db.reset();
    m_catalogue.reset();
  }

  cta::RelationalDBTestWrapper& getDb() {
    cta::RelationalDBTestWrapper* const ptr = m_db.get();
    if (nullptr == ptr) {
      throw FailedToGetDatabase();
    }
    return *ptr;
  }

  static const std::string s_systemHost;
  static const std::string s_adminHost;
  static const std::string s_userHost;

  static const std::string s_system;
  static const std::string s_admin;
  static const std::string s_user;

  static const cta::common::dataStructures::SecurityIdentity s_systemOnSystemHost;

  static const cta::common::dataStructures::SecurityIdentity s_adminOnAdminHost;
  static const cta::common::dataStructures::SecurityIdentity s_adminOnUserHost;

  static const cta::common::dataStructures::SecurityIdentity s_userOnAdminHost;
  static const cta::common::dataStructures::SecurityIdentity s_userOnUserHost;

private:
  // Prevent copying
  RelationalDBTest(const RelationalDBTest&) = delete;

  // Prevent assignment
  RelationalDBTest& operator=(const RelationalDBTest&) = delete;

  std::unique_ptr<cta::RelationalDBTestWrapper> m_db;

  std::unique_ptr<cta::catalogue::Catalogue> m_catalogue;
};  // class RelationalDBTest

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

TEST_P(RelationalDBTest, repackArchiveJobStartTimeIsResetWhenRetrieveJobIsTransformed) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  // The repack queue tables carry a foreign key on REPACK_REQUEST_ID, so the repack request has
  // to exist before a repack retrieve job can be inserted below.
  const std::string vid = "V10000";
  auto mountPolicy = makeMountPolicy(1000);
  cta::SchedulerDatabase::QueueRepackRequest repackRequest(
    vid,
    "/repack/buffer",
    cta::common::dataStructures::RepackInfo::Type::MoveAndAddCopies,
    mountPolicy,
    false,
    10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);

  // Retrieving a repack tape takes hours, so by the time its retrieve jobs are transformed into
  // archive jobs they are already far older than any MIN_ARCHIVE_REQUEST_AGE.
  const uint64_t now = static_cast<uint64_t>(cta::utils::getCurrentEpochTime());
  const uint64_t retrieveStartTime = now - 100000;
  constexpr uint64_t creationTime = 500;

  {
    auto conn = db.getRelationalDB().getConn();

    uint64_t repackRequestId = 0;
    {
      auto stmt = conn.createStmt("SELECT REPACK_REQUEST_ID FROM REPACK_REQUEST_TRACKING WHERE VID = :VID");
      stmt.bindString(":VID", vid);
      auto rset = stmt.executeQuery();
      ASSERT_TRUE(rset.next());
      repackRequestId = rset.columnUint64("REPACK_REQUEST_ID");
    }

    // Insert the finished repack retrieve job directly: driving a repack retrieve all the way to
    // RJS_ToReportToRepackForSuccess through the scheduler would need a full tape session.
    // REPACK_REARCHIVE_COPY_NBS lists both the repacked copy (1, inserted by the transformation's
    // BASE_INSERT) and an additional copy (2, inserted by its ALTERNATE_INSERT), so that both
    // insert branches are covered.
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_RETRIEVE_ACTIVE_QUEUE (
        REPACK_REQUEST_ID,
        RETRIEVE_REQUEST_ID,
        REQUEST_JOB_COUNT,
        STATUS,
        ARCHIVE_FILE_ID,
        CREATION_TIME,
        START_TIME,
        STORAGE_CLASS,
        SIZE_IN_BYTES,
        VID,
        TAPE_POOL,
        MOUNT_POLICY,
        PRIORITY,
        MIN_RETRIEVE_REQUEST_AGE,
        COPY_NB,
        MOUNT_ID,
        REPACK_REARCHIVE_COPY_NBS,
        REPACK_REARCHIVE_TAPE_POOLS
      ) VALUES (
        :REPACK_REQUEST_ID,
        777,
        1,
        :STATUS,
        555,
        :CREATION_TIME,
        :START_TIME,
        :STORAGE_CLASS,
        1000,
        :VID,
        'tapePoolA',
        'mountPolicy',
        1,
        3600,
        1,
        42,
        '1,2',
        'tapePoolA,tapePoolB'
      )
    )SQL");
    stmt.bindUint64(":REPACK_REQUEST_ID", repackRequestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToReportToRepackForSuccess));
    stmt.bindUint64(":CREATION_TIME", creationTime);
    stmt.bindUint64(":START_TIME", retrieveStartTime);
    stmt.bindString(":STORAGE_CLASS", s_storageClassName);
    stmt.bindString(":VID", vid);
    stmt.executeNonQuery();
  }
  // Let the connection go back to the pool before the transformation asks for its own ones.

  const uint64_t beforeTransform = static_cast<uint64_t>(cta::utils::getCurrentEpochTime());
  db.getNextSuccessfulRetrieveRepackReportBatch(lc);
  const uint64_t afterTransform = static_cast<uint64_t>(cta::utils::getCurrentEpochTime());

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt(R"SQL(
    SELECT TAPE_POOL, START_TIME, CREATION_TIME
    FROM REPACK_ARCHIVE_PENDING_QUEUE
    ORDER BY COPY_NB
  )SQL");
  auto rset = stmt.executeQuery();

  std::list<std::string> tapePools;
  while (rset.next()) {
    tapePools.emplace_back(rset.columnString("TAPE_POOL"));
    // The age the mount decision sees has to be the age of the job in the archive queue: the
    // ARCHIVE_QUEUE_SUMMARY/REPACK_ARCHIVE_QUEUE_SUMMARY views compare MIN(START_TIME) against
    // MIN_ARCHIVE_REQUEST_AGE, so a START_TIME carried over from the retrieve job makes the
    // archive job look old enough to mount the moment it is queued. The stamp has to be the one
    // taken while the transformation ran: neither the retrieve job's own (far in the past) nor
    // anything in the future. Postgres rounds the EXTRACT(EPOCH ...)::BIGINT cast rather than
    // truncating it, so the upper bound allows for one second of rounding up.
    const uint64_t startTime = rset.columnUint64("START_TIME");
    ASSERT_GE(startTime, beforeTransform);
    ASSERT_LE(startTime, afterTransform + 1);
    // CREATION_TIME is not part of the age check and keeps tracking the original request.
    ASSERT_EQ(creationTime, rset.columnUint64("CREATION_TIME"));
  }
  // One archive job for the repacked copy (BASE_INSERT), one for the additional copy
  // (ALTERNATE_INSERT).
  ASSERT_EQ((std::list<std::string> {"tapePoolA", "tapePoolB"}), tapePools);

  // MoveAndAddCopies: the recalled copy (1) IS itself a rearchive target (it is being moved), so
  // it must still be credited as retrieved - confirms RETRIEVED_FILE_STATS (added to fix
  // AddCopiesOnly, where the recalled copy never is a target) did not change this case, which
  // used to derive the same count from BASE_INSERTED_COUNT instead.
  {
    auto stmt2 = conn.createStmt("SELECT RETRIEVED_FILES FROM REPACK_REQUEST_TRACKING WHERE VID = :VID");
    stmt2.bindString(":VID", vid);
    auto rset2 = stmt2.executeQuery();
    ASSERT_TRUE(rset2.next());
    ASSERT_EQ(1u, rset2.columnUint64("RETRIEVED_FILES"));
  }
}

// AddCopiesOnly rows never list their recalled copy in REPACK_REARCHIVE_COPY_NBS (read, not
// rearchived), so BASE_INSERT fires for neither row below. Deriving retrieve progress from
// BASE_INSERTED_COUNT therefore credited zero, and the user-provided (never-mounted) row in the
// same batch underflowed the unsigned subtraction, failing the BIGINT bind with "value out of
// range for type bigint".
TEST_P(RelationalDBTest, repackAddCopiesOnlyRetrieveProgressCountsCorrectlyAndDoesNotOverflow) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-ADDCOPIES";
  auto mountPolicy = makeMountPolicy(1000);
  cta::SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                           "/repack/buffer",
                                                           cta::common::dataStructures::RepackInfo::Type::AddCopiesOnly,
                                                           mountPolicy,
                                                           false,
                                                           10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);

  // getRepackRequestId() is defined later in this file, so it is not yet visible here - look the
  // ID up directly, the same way repackArchiveJobStartTimeIsResetWhenRetrieveJobIsTransformed()
  // above does.
  uint64_t repackRequestId = 0;
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT REPACK_REQUEST_ID FROM REPACK_REQUEST_TRACKING WHERE VID = :VID");
    stmt.bindString(":VID", vid);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    repackRequestId = rset.columnUint64("REPACK_REQUEST_ID");
  }

  {
    auto conn = db.getRelationalDB().getConn();
    // Row 1: a genuinely retrieved file (MOUNT_ID set, as a real tape mount would leave it).
    // Row 2: a user-provided file (MOUNT_ID NULL, pre-staged rather than recalled from tape) -
    // the combination that used to trigger the BIGINT overflow.
    // Two distinct placeholder names per shared value (:REPACK_REQUEST_ID/2, :STATUS/2,
    // :STORAGE_CLASS/2, :VID/2) - ParamNameToIdx rejects a repeated :name as a duplicate even
    // across two different VALUES tuples of the same INSERT, so each textual occurrence needs its
    // own name, not just a stylistic preference.
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_RETRIEVE_ACTIVE_QUEUE (
        REPACK_REQUEST_ID, RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID,
        CREATION_TIME, START_TIME, STORAGE_CLASS, SIZE_IN_BYTES, VID, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_RETRIEVE_REQUEST_AGE, COPY_NB, MOUNT_ID, REPACK_REARCHIVE_COPY_NBS,
        REPACK_REARCHIVE_TAPE_POOLS
      ) VALUES
      (:REPACK_REQUEST_ID, 881, 1, :STATUS, 991, 500, 500, :STORAGE_CLASS, 1000, :VID, 'tapePoolA',
       'mountPolicy', 1, 3600, 1, 42, '2', 'tapePoolB'),
      (:REPACK_REQUEST_ID2, 882, 1, :STATUS2, 992, 500, 500, :STORAGE_CLASS2, 2000, :VID2, 'tapePoolA',
       'mountPolicy', 1, 3600, 1, NULL, '2', 'tapePoolB')
    )SQL");
    stmt.bindUint64(":REPACK_REQUEST_ID", repackRequestId);
    stmt.bindUint64(":REPACK_REQUEST_ID2", repackRequestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToReportToRepackForSuccess));
    stmt.bindString(":STATUS2", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToReportToRepackForSuccess));
    stmt.bindString(":STORAGE_CLASS", s_storageClassName);
    stmt.bindString(":STORAGE_CLASS2", s_storageClassName);
    stmt.bindString(":VID", vid);
    stmt.bindString(":VID2", vid);
    stmt.executeNonQuery();
  }

  // Before the fix, this call throws "value out of range for type bigint" instead of returning.
  ASSERT_NO_THROW(db.getNextSuccessfulRetrieveRepackReportBatch(lc));

  auto conn = db.getRelationalDB().getConn();
  {
    // Neither row's own copy (1) is a rearchive target, so BASE_INSERT must write nothing -
    // both archive jobs come from ALTERNATE_INSERT, for copy 2.
    auto stmt = conn.createStmt("SELECT COPY_NB, COUNT(*) AS C FROM REPACK_ARCHIVE_PENDING_QUEUE GROUP BY COPY_NB");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("COPY_NB"));
    ASSERT_EQ(2u, rset.columnUint64("C"));
    ASSERT_FALSE(rset.next());
  }
  {
    // Only the genuinely retrieved row (row 1) counts - the user-provided one (row 2) must not,
    // and must not have corrupted the count via the old subtraction either.
    auto stmt = conn.createStmt("SELECT RETRIEVED_FILES FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :ID");
    stmt.bindUint64(":ID", repackRequestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("RETRIEVED_FILES"));
  }
}

// Inserts a fixture row directly into REPACK_ARCHIVE_PENDING_QUEUE: driving a repack archive
// job to this point through the scheduler would need a full tape session (see the retrieve
// equivalent above). Only VID/DRIVE/HOST/MOUNT_TYPE/LOGICAL_LIBRARY/MOUNT_ID are omitted - those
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
  // No FK on ARCHIVE_REQUEST_ID in this queue - reusing archiveFileId keeps the fixture simple.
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
// destVid, exactly as a tape server would - so the job objects returned by its getNextJobBatch()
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

// Covers: repack transfer fails with retries left - requeued, not reported as a failure yet.
// Also covers a repack catalogue-update failure: MigrationReportPacker.cpp routes that through
// failTransfer() too (only FailedReportMoveToQueue reaches failReport(), see the
// bookkeeping-recovery test below), so this one test exercises both scenarios.
TEST_P(RelationalDBTest, repackArchiveTransferFailureIsRequeuedBeforeExceedingRetries) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-RETRY";
  const std::string tapePool = "repackTapePoolRetry";
  auto mountPolicy = makeMountPolicy(1000);
  SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                      "/repack/buffer",
                                                      common::dataStructures::RepackInfo::Type::MoveOnly,
                                                      mountPolicy,
                                                      false,
                                                      10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  const uint64_t repackRequestId = getRepackRequestId(db.getRelationalDB(), vid);

  constexpr uint64_t archiveFileId = 990001;
  constexpr uint64_t sizeInBytes = 5000;
  {
    auto conn = db.getRelationalDB().getConn();
    // One retry below its limit: this failure must be requeued, not reported as terminal.
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePool,
                                  sizeInBytes,
                                  /*totalRetries=*/0,
                                  /*maxTotalRetries=*/2,
                                  /*totalReportRetries=*/0,
                                  /*maxReportRetries=*/2);
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-REPACK-RETRY-DEST");
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  // Simulate the physical transfer failing, exactly as MigrationReportPacker's
  // FailedReportCatalogueUpdate/transfer-error handling calls failTransfer() on the job.
  jobs.front()->failTransfer("simulated transfer failure", lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt(
      "SELECT STATUS, TOTAL_RETRIES FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack), rset.columnString("STATUS"));
    ASSERT_EQ(1u, rset.columnUint64("TOTAL_RETRIES"));
    ASSERT_FALSE(rset.next());
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("C"));
  }

  const auto repackInfo = db.getRepackInfo(vid);
  ASSERT_EQ(0u, repackInfo.failedFilesToArchive);
  ASSERT_EQ(0u, repackInfo.failedBytesToArchive);
}

// Covers: "repack transfer fails on its last retry" - must be reported as a failure, moved to
// REPACK_ARCHIVE_FAILED_QUEUE, and correctly accounted for on the repack request.
TEST_P(RelationalDBTest, repackArchiveTransferFailureExceedsRetriesMovesToFailedQueueAndAccounts) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-EXCEED";
  const std::string tapePool = "repackTapePoolExceed";
  auto mountPolicy = makeMountPolicy(1000);
  SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                      "/repack/buffer",
                                                      common::dataStructures::RepackInfo::Type::MoveOnly,
                                                      mountPolicy,
                                                      false,
                                                      10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  const uint64_t repackRequestId = getRepackRequestId(db.getRelationalDB(), vid);

  constexpr uint64_t archiveFileId = 990002;
  constexpr uint64_t sizeInBytes = 7000;
  {
    auto conn = db.getRelationalDB().getConn();
    // Already on its last retry: this failure must be terminal.
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePool,
                                  sizeInBytes,
                                  /*totalRetries=*/1,
                                  /*maxTotalRetries=*/2,
                                  /*totalReportRetries=*/0,
                                  /*maxReportRetries=*/2);
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-REPACK-EXCEED-DEST");
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->failTransfer("simulated terminal transfer failure", lc);

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT STATUS FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForFailure),
              rset.columnString("STATUS"));
  }

  // maintd's RepackReportRoutine equivalent: drains the failed-report batch, moving the row to
  // REPACK_ARCHIVE_FAILED_QUEUE and crediting the repack request's failure statistics.
  db.getNextFailedArchiveRepackReportBatch(lc);

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("C"));
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("C"));
  }

  const auto repackInfo = db.getRepackInfo(vid);
  ASSERT_EQ(1u, repackInfo.failedFilesToArchive);
  ASSERT_EQ(sizeInBytes, repackInfo.failedBytesToArchive);
}

// Covers: repack transfer and catalogue update both succeed, but the write recording that in
// the scheduler DB fails - failReport() is only reachable once the catalogue write already
// committed (ArchiveMount::reportJobsBatchTransferred()'s catalogue_updated gate). This is the
// bug fixed in updateJobStatusForFailedReport(): it must recover the lost write (row ends up
// ReadyForDeletion) rather than no-op against the wrong table or mislabel a success as a failure.
TEST_P(RelationalDBTest, repackArchiveBookkeepingReportFailureRecoversAsSuccessAndAccounts) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-BKFAIL";
  const std::string tapePool = "repackTapePoolBkFail";
  auto mountPolicy = makeMountPolicy(1000);
  SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                      "/repack/buffer",
                                                      common::dataStructures::RepackInfo::Type::MoveOnly,
                                                      mountPolicy,
                                                      false,
                                                      10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  const uint64_t repackRequestId = getRepackRequestId(db.getRelationalDB(), vid);

  constexpr uint64_t archiveFileId = 990003;
  constexpr uint64_t sizeInBytes = 9000;
  {
    auto conn = db.getRelationalDB().getConn();
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePool,
                                  sizeInBytes,
                                  /*totalRetries=*/0,
                                  /*maxTotalRetries=*/2,
                                  /*totalReportRetries=*/0,
                                  /*maxReportRetries=*/2);
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-REPACK-BKFAIL-DEST");
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  // Simulate the scheduler-DB bookkeeping write failing after a successful transfer by calling
  // failReport() directly, exactly as MigrationReportPacker's FailedReportMoveToQueue catch does.
  jobs.front()->failReport("simulated scheduler bookkeeping write failure", lc);

  {
    // Recovered, not failed out: still in ACTIVE, ReadyForDeletion.
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT STATUS FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::ReadyForDeletion), rset.columnString("STATUS"));
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("C"));
  }

  // maintd's RepackReportRoutine equivalent: drains the successful-report batch, deleting the
  // row and crediting the repack request's progress statistics.
  db.getNextSuccessfulArchiveRepackReportBatch(lc);

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("C"));
  }

  const auto repackInfo = db.getRepackInfo(vid);
  ASSERT_EQ(1u, repackInfo.archivedFiles);
  ASSERT_EQ(sizeInBytes, repackInfo.archivedBytes);
}

// Covers the multi-copy case of the same bug: updateRepackJobSuccess() only moves ALL copies of
// a REQUEST_JOB_COUNT > 1 request to ReadyForDeletion once every copy has reported success -
// until then it marks just the reporting copy AJS_ToReportToRepackForSuccess. Recovering copy
// 1's failure must not jump straight to ReadyForDeletion while copy 2 hasn't transferred yet,
// or getNextSuccessfulArchiveRepackReportBatch() would delete the source file prematurely.
TEST_P(RelationalDBTest, repackArchiveBookkeepingReportFailureRecoversMultiCopyCorrectly) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-MULTICOPY";
  const std::string tapePoolA = "repackTapePoolMultiCopyA";
  const std::string tapePoolB = "repackTapePoolMultiCopyB";
  auto mountPolicy = makeMountPolicy(1000);
  SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                      "/repack/buffer",
                                                      common::dataStructures::RepackInfo::Type::MoveAndAddCopies,
                                                      mountPolicy,
                                                      false,
                                                      10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  const uint64_t repackRequestId = getRepackRequestId(db.getRelationalDB(), vid);

  // Two copies of the same logical file (same ARCHIVE_FILE_ID), one per tape pool - the usual
  // shape for a MoveAndAddCopies repack destination.
  constexpr uint64_t archiveFileId = 990004;
  constexpr uint64_t sizeInBytes = 11000;
  {
    auto conn = db.getRelationalDB().getConn();
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePoolA,
                                  sizeInBytes,
                                  /*totalRetries=*/0,
                                  /*maxTotalRetries=*/2,
                                  /*totalReportRetries=*/0,
                                  /*maxReportRetries=*/2,
                                  /*copyNb=*/1,
                                  /*requestJobCount=*/2);
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePoolB,
                                  sizeInBytes,
                                  /*totalRetries=*/0,
                                  /*maxTotalRetries=*/2,
                                  /*totalReportRetries=*/0,
                                  /*maxReportRetries=*/2,
                                  /*copyNb=*/2,
                                  /*requestJobCount=*/2);
  }

  // Copy 1 transfers and its catalogue update succeeds, but the scheduler-DB bookkeeping write
  // fails. Copy 2 has not even been dispatched yet.
  auto mountA = createRepackArchiveMount(db, lc, tapePoolA, "V-MULTICOPY-DESTA");
  auto jobsA = mountA->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsA.size());
  jobsA.front()->failReport("simulated scheduler bookkeeping write failure for copy 1", lc);

  {
    // Copy 1: recovered to the intermediate "waiting for siblings" status, NOT ReadyForDeletion,
    // and NOT deleted - the request is not complete yet.
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(
      "SELECT STATUS FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID AND COPY_NB = 1");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForSuccess),
              rset.columnString("STATUS"));
  }
  {
    // Copy 2: still sitting in PENDING, completely untouched by copy 1's recovery.
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(
      "SELECT STATUS FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID AND COPY_NB = 2");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack), rset.columnString("STATUS"));
  }
  {
    // Nothing credited or deleted yet - the request is still incomplete.
    const auto repackInfoMidway = db.getRepackInfo(vid);
    ASSERT_EQ(0u, repackInfoMidway.archivedFiles);
    ASSERT_EQ(0u, repackInfoMidway.archivedBytes);
  }

  // Now copy 2 transfers, its catalogue update succeeds, and its scheduler-DB bookkeeping write
  // fails too - this is the last copy, so the recovery must complete the whole request.
  auto mountB = createRepackArchiveMount(db, lc, tapePoolB, "V-MULTICOPY-DESTB");
  auto jobsB = mountB->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());
  jobsB.front()->failReport("simulated scheduler bookkeeping write failure for copy 2", lc);

  {
    // Both copies are now ReadyForDeletion together.
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(
      "SELECT COPY_NB, STATUS FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID "
      "ORDER BY COPY_NB");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    for (int expectedCopyNb : {1, 2}) {
      ASSERT_TRUE(rset.next());
      ASSERT_EQ(static_cast<uint64_t>(expectedCopyNb), rset.columnUint64("COPY_NB"));
      ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::ReadyForDeletion), rset.columnString("STATUS"));
    }
    ASSERT_FALSE(rset.next());
  }

  // maintd's RepackReportRoutine equivalent: drains the successful-report batch, deleting both
  // copies and crediting the repack request's progress statistics once per copy.
  db.getNextSuccessfulArchiveRepackReportBatch(lc);

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("C"));
  }

  const auto repackInfo = db.getRepackInfo(vid);
  ASSERT_EQ(2u, repackInfo.archivedFiles);
  ASSERT_EQ(2 * sizeInBytes, repackInfo.archivedBytes);
}

// Regression test for updateRepackJobSuccess() settling on bare ARCHIVE_FILE_ID with no STATUS
// guard. Unlike the test above, where copy 2 still sits in the PENDING table when copy 1 settles,
// this dispatches BOTH copies into REPACK_ARCHIVE_ACTIVE_QUEUE first - before the fix, copy 1's
// settlement then marked the still-transferring copy 2 AJS_ToReportToRepackForSuccess purely for
// sharing its ARCHIVE_FILE_ID.
TEST_P(RelationalDBTest, repackArchiveBookkeepingReportFailureDoesNotTouchInFlightSibling) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-INFLIGHT";
  const std::string tapePoolA = "repackTapePoolInFlightA";
  const std::string tapePoolB = "repackTapePoolInFlightB";
  auto mountPolicy = makeMountPolicy(1000);
  SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                      "/repack/buffer",
                                                      common::dataStructures::RepackInfo::Type::MoveAndAddCopies,
                                                      mountPolicy,
                                                      false,
                                                      10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  const uint64_t repackRequestId = getRepackRequestId(db.getRelationalDB(), vid);

  constexpr uint64_t archiveFileId = 990005;
  constexpr uint64_t sizeInBytes = 11000;
  {
    auto conn = db.getRelationalDB().getConn();
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePoolA,
                                  sizeInBytes,
                                  /*totalRetries=*/0,
                                  /*maxTotalRetries=*/2,
                                  /*totalReportRetries=*/0,
                                  /*maxReportRetries=*/2,
                                  /*copyNb=*/1,
                                  /*requestJobCount=*/2);
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePoolB,
                                  sizeInBytes,
                                  /*totalRetries=*/0,
                                  /*maxTotalRetries=*/2,
                                  /*totalReportRetries=*/0,
                                  /*maxReportRetries=*/2,
                                  /*copyNb=*/2,
                                  /*requestJobCount=*/2);
  }

  // Both copies dispatched into REPACK_ARCHIVE_ACTIVE_QUEUE before either settles - copy 2 is
  // genuinely in flight, not merely queued, when copy 1's success is processed below.
  auto mountA = createRepackArchiveMount(db, lc, tapePoolA, "V-INFLIGHT-DESTA");
  auto jobsA = mountA->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsA.size());
  auto mountB = createRepackArchiveMount(db, lc, tapePoolB, "V-INFLIGHT-DESTB");
  auto jobsB = mountB->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());

  // Copy 1 transfers and its catalogue update succeeds, but the scheduler-DB bookkeeping write
  // fails - recovered the same way as the test above.
  jobsA.front()->failReport("simulated scheduler bookkeeping write failure for copy 1", lc);

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(
      "SELECT COPY_NB, STATUS FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID "
      "ORDER BY COPY_NB");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();

    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("COPY_NB"));
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForSuccess),
              rset.columnString("STATUS"));

    // Copy 2 must be untouched: still actively transferring, not jumped to success just because
    // it shares copy 1's ARCHIVE_FILE_ID.
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("COPY_NB"));
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack), rset.columnString("STATUS"));

    ASSERT_FALSE(rset.next());
  }
  {
    // Nothing credited or deleted yet - the request is still incomplete.
    const auto repackInfoMidway = db.getRepackInfo(vid);
    ASSERT_EQ(0u, repackInfoMidway.archivedFiles);
    ASSERT_EQ(0u, repackInfoMidway.archivedBytes);
  }

  // Now copy 2 also transfers and settles the same way - this is the last copy, so the recovery
  // must complete the whole request.
  jobsB.front()->failReport("simulated scheduler bookkeeping write failure for copy 2", lc);

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(
      "SELECT COPY_NB, STATUS FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID "
      "ORDER BY COPY_NB");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    for (int expectedCopyNb : {1, 2}) {
      ASSERT_TRUE(rset.next());
      ASSERT_EQ(static_cast<uint64_t>(expectedCopyNb), rset.columnUint64("COPY_NB"));
      ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::ReadyForDeletion), rset.columnString("STATUS"));
    }
    ASSERT_FALSE(rset.next());
  }

  db.getNextSuccessfulArchiveRepackReportBatch(lc);

  const auto repackInfo = db.getRepackInfo(vid);
  ASSERT_EQ(2u, repackInfo.archivedFiles);
  ASSERT_EQ(2 * sizeInBytes, repackInfo.archivedBytes);
}

// Two-connection regression test for the lock order of updateRepackRequestsProgress(): a batch
// spanning several repack requests must lock their tracking rows in REPACK_REQUEST_ID order
// (ORDER BY before FOR NO KEY UPDATE), or two concurrent batches over overlapping requests can
// deadlock A-then-B against B-then-A. Connection 1 pre-locks the HIGHER id - where an ordered
// worker comes to wait - so once the worker blocks, a NOWAIT probe of the LOWER id must fail
// (the ordered worker already holds it). An unordered worker waiting on the higher id would hold
// nothing, the probe would succeed, and a deadlock-aborted batch would additionally fail the
// final counter checks.
TEST_P(RelationalDBTest, repackProgressBatchLocksTrackingRowsInRequestIdOrder) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  // Two repack requests; REPACK_REQUEST_ID is BIGSERIAL, so the first queued gets the lower id.
  auto mountPolicy = makeMountPolicy(1000);
  for (const std::string vid : {"V-LOCKORD-A", "V-LOCKORD-B"}) {
    SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                        "/repack/buffer",
                                                        common::dataStructures::RepackInfo::Type::AddCopiesOnly,
                                                        mountPolicy,
                                                        false,
                                                        10);
    repackRequest.m_creationLog = {"user", "host", 1000};
    db.queueRepack(repackRequest, lc);
  }
  const uint64_t idA = getRepackRequestId(db.getRelationalDB(), "V-LOCKORD-A");
  const uint64_t idB = getRepackRequestId(db.getRelationalDB(), "V-LOCKORD-B");
  ASSERT_LT(idA, idB);

  // One finished retrieve row per request, so a single progress batch spans both.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_RETRIEVE_ACTIVE_QUEUE (
        REPACK_REQUEST_ID, RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID,
        CREATION_TIME, START_TIME, STORAGE_CLASS, SIZE_IN_BYTES, VID, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_RETRIEVE_REQUEST_AGE, COPY_NB, MOUNT_ID, REPACK_REARCHIVE_COPY_NBS,
        REPACK_REARCHIVE_TAPE_POOLS
      ) VALUES
      (:REPACK_REQUEST_ID_A, 883, 1, :STATUS_A, 993, 500, 500, :STORAGE_CLASS_A, 1000, :VID_A, 'tapePoolA',
       'mountPolicy', 1, 3600, 1, 42, '2', 'tapePoolB'),
      (:REPACK_REQUEST_ID_B, 884, 1, :STATUS_B, 994, 500, 500, :STORAGE_CLASS_B, 1000, :VID_B, 'tapePoolA',
       'mountPolicy', 1, 3600, 1, 43, '2', 'tapePoolB')
    )SQL");
    stmt.bindUint64(":REPACK_REQUEST_ID_A", idA);
    stmt.bindUint64(":REPACK_REQUEST_ID_B", idB);
    stmt.bindString(":STATUS_A", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToReportToRepackForSuccess));
    stmt.bindString(":STATUS_B", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToReportToRepackForSuccess));
    stmt.bindString(":STORAGE_CLASS_A", s_storageClassName);
    stmt.bindString(":STORAGE_CLASS_B", s_storageClassName);
    stmt.bindString(":VID_A", "V-LOCKORD-A");
    stmt.bindString(":VID_B", "V-LOCKORD-B");
    stmt.executeNonQuery();
  }

  // Connection 1 locks the higher id. Its backend pid identifies it as the blocker below.
  auto conn1 = db.getRelationalDB().getConn();
  conn1.executeNonQuery("BEGIN");
  uint64_t conn1Pid = 0;
  {
    auto stmt = conn1.createStmt("SELECT PG_BACKEND_PID() AS PID");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    conn1Pid = rset.columnUint64("PID");
  }
  {
    auto stmt = conn1.createStmt(
      "SELECT REPACK_REQUEST_ID FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :ID FOR NO KEY UPDATE");
    stmt.bindUint64(":ID", idB);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  // The worker transforms both rows and updates both tracking rows in one transaction - the
  // production path through updateRepackRequestsProgress(). It must block on the higher id.
  // catch (...) so an unexpected exception fails this test via the counter checks below instead
  // of escaping the thread and std::terminate()ing the whole test binary.
  std::thread worker([&db] {
    try {
      auto workerLogger = makeLogger();
      cta::log::LogContext workerLc(*workerLogger);
      db.getNextSuccessfulRetrieveRepackReportBatch(workerLc);
    } catch (...) {}
  });

  // Wait until a session blocked BY conn1 sits in a row-lock wait (no gtest assertions while the
  // thread runs and locks are held - every exit path below must still rollback and join).
  // Polled from a separate autocommit connection: activity views are snapshotted per transaction,
  // so polling inside conn1's open transaction would keep re-reading the first poll's snapshot.
  // pg_blocking_pids() scopes the wait to OUR worker, not any unrelated session's.
  bool sawLockWait = false;
  {
    auto pollConn = db.getRelationalDB().getConn();
    for (int i = 0; i < 100 && !sawLockWait; i++) {
      auto stmt = pollConn.createStmt("SELECT COUNT(*) AS C FROM PG_STAT_ACTIVITY "
                                      "WHERE WAIT_EVENT_TYPE = 'Lock' "
                                      "AND CAST(:BLOCKER_PID AS INTEGER) = ANY(PG_BLOCKING_PIDS(PID))");
      stmt.bindUint64(":BLOCKER_PID", conn1Pid);
      auto rset = stmt.executeQuery();
      rset.next();
      sawLockWait = rset.columnUint64("C") > 0;
      if (!sawLockWait) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    }
  }

  bool probeThrew = false;
  if (sawLockWait) {
    try {
      auto stmt = conn1.createStmt("SELECT REPACK_REQUEST_ID FROM REPACK_REQUEST_TRACKING "
                                   "WHERE REPACK_REQUEST_ID = :ID FOR NO KEY UPDATE NOWAIT");
      stmt.bindUint64(":ID", idA);
      auto rset = stmt.executeQuery();
      rset.next();
    } catch (...) {
      probeThrew = true;  // lock_not_available: the waiting worker already holds the lower id
    }
  }

  conn1.rollback();  // also clears the aborted-transaction state the failed NOWAIT probe left
  worker.join();

  ASSERT_TRUE(sawLockWait);
  EXPECT_TRUE(probeThrew) << "worker waited on the higher REPACK_REQUEST_ID without holding the lower one - "
                             "tracking-row locks are not taken in id order";

  // Both requests credited - this would also catch a deadlock-aborted batch.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT RETRIEVED_FILES FROM REPACK_REQUEST_TRACKING "
                                "WHERE REPACK_REQUEST_ID IN (:IDA, :IDB) ORDER BY REPACK_REQUEST_ID");
    stmt.bindUint64(":IDA", idA);
    stmt.bindUint64(":IDB", idB);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("RETRIEVED_FILES"));
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("RETRIEVED_FILES"));
    ASSERT_FALSE(rset.next());
  }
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
