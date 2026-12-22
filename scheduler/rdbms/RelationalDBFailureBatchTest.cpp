/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/RelationalDBTestFixture.hpp"
#include "scheduler/rdbms/postgres/RetrieveJobQueue.hpp"

#include <algorithm>
#include <list>
#include <memory>
#include <optional>
#include <string>
#include <utility>

// Tests for failTransferBatch() and failReportBatch() of ArchiveMount and RetrieveMount, for
// user jobs. They cover the requeue group and the exceed-retries group, multi-copy requests,
// and the end of the within-mount retries. They also cover the rotation to an alternate copy,
// mixed batches, and the failure log. See
// docs/content/dev/internals/shared-state/scheduler-db/postgresql/failure-handling.md.

namespace unitTests {

// Inserts a user retrieve job, ready for a mount, with two real alternate copies. The helper
// queueRetrieveJob() gives a job one alternate, which is the job itself, so a rotation there has
// nothing to move to. A test that uses this helper makes the rotation branch of
// RetrieveRdbJob::prepareFailTransfer() select a different copy.
void insertRetrievePendingJobWithAlternates(cta::rdbms::Conn& conn,
                                            uint64_t archiveFileId,
                                            const std::string& vid,
                                            const std::string& tapePool,
                                            // std::nullopt = no alternates, matching what
                                            // optionalAlternateList() stores for an empty list
                                            const std::optional<std::string>& alternateVids,
                                            const std::optional<std::string>& alternateCopyNbs,
                                            const std::optional<std::string>& alternateFSeqs,
                                            const std::optional<std::string>& alternateBlockIds,
                                            uint8_t copyNb,
                                            uint64_t fSeq,
                                            uint64_t blockId,
                                            uint32_t maxTotalRetries,
                                            uint32_t maxRetriesWithinMount) {
  auto stmt = conn.createStmt(R"SQL(
    INSERT INTO RETRIEVE_PENDING_QUEUE (
      RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID,
      SIZE_IN_BYTES, CREATION_TIME, START_TIME, STORAGE_CLASS, VID, TAPE_POOL, MOUNT_POLICY,
      PRIORITY, MIN_RETRIEVE_REQUEST_AGE, COPY_NB, FSEQ, BLOCK_ID,
      ALTERNATE_VIDS, ALTERNATE_COPY_NBS, ALTERNATE_FSEQS, ALTERNATE_BLOCK_IDS,
      RETRIEVE_REPORT_URL, RETRIEVE_ERROR_REPORT_URL, REQUESTER_NAME, REQUESTER_GROUP, DST_URL,
      RETRIES_WITHIN_MOUNT, TOTAL_RETRIES, LAST_MOUNT_WITH_FAILURE,
      MAX_TOTAL_RETRIES, MAX_RETRIES_WITHIN_MOUNT, TOTAL_REPORT_RETRIES, MAX_REPORT_RETRIES,
      DRIVE, HOST, LOGICAL_LIBRARY,
      DISK_INSTANCE, DISK_FILE_ID, DISK_FILE_OWNER_UID, DISK_FILE_GID, DISK_FILE_PATH, CHECKSUMBLOB
    ) VALUES (
      :RETRIEVE_REQUEST_ID, 1, :STATUS, :ARCHIVE_FILE_ID,
      1000, 500, :START_TIME, :STORAGE_CLASS, :VID, :TAPE_POOL, 'mountPolicy',
      1, 0, :COPY_NB, :FSEQ, :BLOCK_ID,
      :ALT_VIDS, :ALT_COPY_NBS, :ALT_FSEQS, :ALT_BLOCK_IDS,
      'test://retrieve-report-url', 'test://retrieve-error-report-url', 'user', 'group',
      'root://disk/alt-rotation',
      0, 0, 0,
      :MAX_TOTAL_RETRIES, :MAX_RETRIES_WITHIN_MOUNT, 0, 2,
      'drive', 'host', 'loglib',
      'diskInstance', :DISK_FILE_ID, 9751, 9752, '/retrieve/path', :CHECKSUMBLOB
    )
  )SQL");
  // Same value as :ARCHIVE_FILE_ID: the statement parser rejects a repeated :name, so the
  // RETRIEVE_REQUEST_ID occurrence needs its own placeholder.
  stmt.bindUint64(":RETRIEVE_REQUEST_ID", archiveFileId);
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  stmt.bindString(":DISK_FILE_ID", std::to_string(archiveFileId));
  stmt.bindBlob(":CHECKSUMBLOB", cta::checksum::ChecksumBlob().serialize());
  stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToTransfer));
  stmt.bindUint64(":START_TIME", static_cast<uint64_t>(cta::utils::getCurrentEpochTime()));
  stmt.bindString(":STORAGE_CLASS", s_storageClassName);
  stmt.bindString(":VID", vid);
  stmt.bindString(":TAPE_POOL", tapePool);
  stmt.bindUint8(":COPY_NB", copyNb);
  stmt.bindUint64(":FSEQ", fSeq);
  stmt.bindUint64(":BLOCK_ID", blockId);
  stmt.bindString(":ALT_VIDS", alternateVids);
  stmt.bindString(":ALT_COPY_NBS", alternateCopyNbs);
  stmt.bindString(":ALT_FSEQS", alternateFSeqs);
  stmt.bindString(":ALT_BLOCK_IDS", alternateBlockIds);
  stmt.bindUint32(":MAX_TOTAL_RETRIES", maxTotalRetries);
  stmt.bindUint32(":MAX_RETRIES_WITHIN_MOUNT", maxRetriesWithinMount);
  stmt.executeNonQuery();
}

TEST_P(RelationalDBTest, archiveFailTransferBatchRequeue) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  queueArchiveJob(db, lc, 222, "tapePoolA", "A2", 2000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // First failure: totalRetries becomes 1, maxTotalRetries=2 → requeue path
  std::vector<SchedulerDatabase::ArchiveJob*> batch;
  for (auto& job : jobs) {
    job->prepareFailTransfer("test failure");
    batch.push_back(job.get());
  }

  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT, MAX(TOTAL_RETRIES) AS MAX_RETRIES FROM ARCHIVE_PENDING_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
    ASSERT_EQ(1u, rset.columnUint64("MAX_RETRIES"));
  }
}

TEST_P(RelationalDBTest, archiveFailTransferBatchExceedRetries) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  queueArchiveJob(db, lc, 222, "tapePoolA", "A2", 2000);
  db.waitSubthreadsComplete();

  // Force maxTotalRetries=1 so first failure immediately exceeds the limit
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // First failure: totalRetries becomes 1 = maxTotalRetries=1 → exceed path
  std::vector<SchedulerDatabase::ArchiveJob*> batch;
  for (auto& job : jobs) {
    job->prepareFailTransfer("test failure");
    batch.push_back(job.get());
  }

  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_PENDING_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

TEST_P(RelationalDBTest, retrieveFailTransferBatchRequeue) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueRetrieveJob(db, lc, 333, "vidA", "A1", 3000);
  queueRetrieveJob(db, lc, 444, "vidA", "A2", 4000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // First failure: totalRetries becomes 1 < maxTotalRetries=6 → requeue path
  std::vector<SchedulerDatabase::RetrieveJob*> batch;
  for (auto& job : jobs) {
    job->prepareFailTransfer("test failure");
    batch.push_back(job.get());
  }

  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT, MAX(TOTAL_RETRIES) AS MAX_RETRIES FROM RETRIEVE_PENDING_QUEUE"
                                " WHERE STATUS = 'RJS_ToTransfer'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
    ASSERT_EQ(1u, rset.columnUint64("MAX_RETRIES"));
  }
}

TEST_P(RelationalDBTest, retrieveFailTransferBatchExceedRetries) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueRetrieveJob(db, lc, 333, "vidA", "A1", 3000);
  queueRetrieveJob(db, lc, 444, "vidA", "A2", 4000);
  db.waitSubthreadsComplete();

  // Force maxTotalRetries=1 so first failure immediately exceeds the limit
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE RETRIEVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // First failure: totalRetries becomes 1 = maxTotalRetries=1 → exceed path
  std::vector<SchedulerDatabase::RetrieveJob*> batch;
  for (auto& job : jobs) {
    job->prepareFailTransfer("test failure");
    batch.push_back(job.get());
  }

  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'RJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_PENDING_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

TEST_P(RelationalDBTest, archiveFailTransferBatchRequeue_multiCopy) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  // One 2-copy request: both copies land in tapePoolA
  queueMultiCopyArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // Fail only the first copy (totalRetries=1 < maxTotalRetries=2 → requeue path)
  // The second copy stays untouched in ARCHIVE_ACTIVE_QUEUE
  auto& failedJob = jobs.front();
  failedJob->prepareFailTransfer("test failure");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {failedJob.get()};

  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // Failed copy is requeued. The other copy stays in the active queue untouched
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT, MAX(TOTAL_RETRIES) AS MAX_RETRIES FROM ARCHIVE_PENDING_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
    ASSERT_EQ(1u, rset.columnUint64("MAX_RETRIES"));
  }
}

TEST_P(RelationalDBTest, archiveFailTransferBatchExceedRetries_multiCopy) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  // One 2-copy request: both copies land in tapePoolA
  queueMultiCopyArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  // Force maxTotalRetries=1 so the first failure immediately exceeds the limit
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // Fail only the first copy (totalRetries=1 = maxTotalRetries=1 → exceed path)
  // req_job_count=2, so failTransferBatchExceedRetries() matches by ARCHIVE_REQUEST_ID and marks
  // both copies AJS_ToReportToUserForFailure.
  auto& failedJob = jobs.front();
  failedJob->prepareFailTransfer("test failure");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {failedJob.get()};

  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // Both copies must carry the failure status. failTransferBatchExceedRetries() matches on
  // ARCHIVE_REQUEST_ID, so it settles the second copy with the first one.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_PENDING_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// The job has no more within-mount retries, but it still has total retries. The requeued row
// must have MOUNT_ID = NULL, so that a different mount can claim it.
TEST_P(RelationalDBTest, archiveFailTransferBatchRequeue_withinMountExhausted) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  // MAX_RETRIES_WITHIN_MOUNT=1, so the first failure uses the within-mount budget.
  // MAX_TOTAL_RETRIES stays at 2, so the job keeps the right to a retry on a new mount.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_RETRIES_WITHIN_MOUNT = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("within-mount exhausted");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // The job goes to a different mount, so the row must have MOUNT_ID = NULL and
  // RETRIES_WITHIN_MOUNT = 0. A counter at its limit would deny the job its within-mount budget
  // if this mount claims the row again. This mount can claim it, because MOUNT_ID is NULL, and
  // updateRetryCounts() resets the counter only for a different mount id.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_PENDING_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser' AND MOUNT_ID IS NULL"
                                " AND RETRIES_WITHIN_MOUNT = 0");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

TEST_P(RelationalDBTest, retrieveFailTransferBatchRequeue_withinMountExhausted) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueRetrieveJob(db, lc, 333, "vidA", "A1", 3000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE RETRIEVE_PENDING_QUEUE SET MAX_RETRIES_WITHIN_MOUNT = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("within-mount exhausted");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_PENDING_QUEUE"
                                " WHERE STATUS = 'RJS_ToTransfer' AND MOUNT_ID IS NULL");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// A retrieve counts its retries per tape, not per mount. A failure under a new mount of the
// same tape must not reset the count. With a reset, a job could use every total retry on one
// bad tape and never move to the tape of its alternate copy.
TEST(RetrieveRetryCounting, retryCountContinuesAcrossMountsOfTheSameTape) {
  cta::schedulerdb::postgres::RetrieveJobQueueRow row;
  row.updateRetryCounts(101);
  EXPECT_EQ(1u, row.retriesWithinMount);
  EXPECT_EQ(1u, row.totalRetries);
  EXPECT_EQ(101u, row.lastMountWithFailure);

  row.updateRetryCounts(202);  // the same tape, mounted in another drive session
  EXPECT_EQ(2u, row.retriesWithinMount);
  EXPECT_EQ(2u, row.totalRetries);
  EXPECT_EQ(202u, row.lastMountWithFailure);
}

// A user retrieve keeps within-mount retries after its first failure. The archive side keeps
// such a row pinned to its mount, but retrieve must not. The batch goes to the database when
// the session reports. A pinned row is then invisible to the next mount of the tape until the
// dead-mount cleanup releases it. A job that must fail several times before its report would
// need one cleanup cycle for each attempt.
TEST_P(RelationalDBTest, retrieveFailTransferBatchRequeue_leavesTheRowUnowned) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueRetrieveJob(db, lc, 334, "vidA", "A1", 3000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("first failure, within-mount retries left");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // Requeued with the attempt counted, and claimable by whichever mount comes next.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_PENDING_QUEUE"
                                " WHERE STATUS = 'RJS_ToTransfer' AND MOUNT_ID IS NULL"
                                " AND RETRIES_WITHIN_MOUNT = 1 AND TOTAL_RETRIES = 1");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// The rotation in RetrieveRdbJob::prepareFailTransfer() reads ALTERNATE_VIDS,
// ALTERNATE_COPY_NBS, ALTERNATE_FSEQS and ALTERNATE_BLOCK_IDS as parallel lists. It uses the
// index that selectNextString() returns. The test above has one alternate, which is the job
// itself, so index 0 changes nothing. An off-by-one error, or a different order between the
// four lists, would pass that test. This job has a second copy, so the rotation must select
// another entry.
TEST_P(RelationalDBTest, retrieveFailTransferBatchRequeue_rotatesToSecondAlternate) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t archiveFileId = 336;
  const std::string vid1 = "V-ALT-ROT-1";
  const std::string vid2 = "V-ALT-ROT-2";
  const std::string tapePool = "altRotationPool";

  {
    auto conn = db.getRelationalDB().getConn();
    // The current copy is copy 1 on vid1, with fSeq=10 and blockId=100. The second alternate is
    // copy 2 on vid2, with fSeq=20 and blockId=200. selectNextString() finds vid1 at index 0 of
    // ALTERNATE_VIDS and returns the entry at index 1, vid2. A correct rotation therefore
    // writes the fields of copy 2, not the fields of copy 1.
    insertRetrievePendingJobWithAlternates(conn,
                                           archiveFileId,
                                           vid1,
                                           tapePool,
                                           vid1 + "," + vid2,
                                           "1,2",
                                           "10,20",
                                           "100,200",
                                           /*copyNb=*/1,
                                           /*fSeq=*/10,
                                           /*blockId=*/100,
                                           /*maxTotalRetries=*/2,
                                           /*maxRetriesWithinMount=*/1);
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  // maxRetriesWithinMount=1. updateRetryCounts() sets retriesWithinMount to 1 on this first
  // failure, because lastMountWithFailure starts at 0 and the real mount id is different. The
  // counter is then at its limit, so prepareFailTransfer() takes the rotation branch.
  jobs.front()->prepareFailTransfer("within-mount exhausted, rotate to second alternate");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // The requeued row must carry the fields of the second alternate: vid2, copy 2, fSeq 20 and
    // blockId 200. An off-by-one error, or a rotation that does nothing, keeps the fields of the
    // first copy. The new mount needs RETRIES_WITHIN_MOUNT = 0.
    auto stmt = conn.createStmt("SELECT VID, COPY_NB, FSEQ, BLOCK_ID, RETRIES_WITHIN_MOUNT, MOUNT_ID"
                                " FROM RETRIEVE_PENDING_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(vid2, rset.columnString("VID"));
    ASSERT_EQ(2u, rset.columnUint64("COPY_NB"));
    ASSERT_EQ(20u, rset.columnUint64("FSEQ"));
    ASSERT_EQ(200u, rset.columnUint64("BLOCK_ID"));
    ASSERT_EQ(0u, rset.columnUint64("RETRIES_WITHIN_MOUNT"));
    ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
    ASSERT_FALSE(rset.next());
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// A row with no alternates can reach the rotation branch. AddCopiesOnly repack rows have empty
// ALTERNATE_* lists, because the recalled source copy is not a rearchive target. The retry
// limits do not depend on those lists. selectNextString() then returns the current VID with
// index 0. That index points outside the empty coordinate vectors, so the row keeps its source
// coordinates.
TEST_P(RelationalDBTest, retrieveFailTransferBatchRequeue_noAlternatesKeepsSourceCoordinates) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t archiveFileId = 337;
  const std::string vid = "V-ALT-EMPTY";
  const std::string tapePool = "altEmptyPool";

  {
    auto conn = db.getRelationalDB().getConn();
    // maxTotalRetries=2 with maxRetriesWithinMount=1: the first failure exhausts the within-mount
    // budget while total budget remains, forcing the rotation branch with nothing to rotate to.
    insertRetrievePendingJobWithAlternates(conn,
                                           archiveFileId,
                                           vid,
                                           tapePool,
                                           /*alternateVids=*/std::nullopt,
                                           /*alternateCopyNbs=*/std::nullopt,
                                           /*alternateFSeqs=*/std::nullopt,
                                           /*alternateBlockIds=*/std::nullopt,
                                           /*copyNb=*/1,
                                           /*fSeq=*/10,
                                           /*blockId=*/100,
                                           /*maxTotalRetries=*/2,
                                           /*maxRetriesWithinMount=*/1);
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("within-mount exhausted with no alternate to rotate to");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // Requeued for a new mount with its source coordinates intact.
    auto stmt = conn.createStmt("SELECT VID, COPY_NB, FSEQ, BLOCK_ID, RETRIES_WITHIN_MOUNT, MOUNT_ID"
                                " FROM RETRIEVE_PENDING_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(vid, rset.columnString("VID"));
    ASSERT_EQ(1u, rset.columnUint64("COPY_NB"));
    ASSERT_EQ(10u, rset.columnUint64("FSEQ"));
    ASSERT_EQ(100u, rset.columnUint64("BLOCK_ID"));
    ASSERT_EQ(0u, rset.columnUint64("RETRIES_WITHIN_MOUNT"));
    ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
    ASSERT_FALSE(rset.next());
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// A single failTransferBatch call may contain a mix of jobs that exceed their total
// retry budget (→ ToReportToUserForFailure) and jobs that are merely requeued.
// Verify the SQL correctly routes them into the two paths within one transaction.
TEST_P(RelationalDBTest, archiveFailTransferBatchMixed) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  queueArchiveJob(db, lc, 222, "tapePoolA", "A2", 2000);
  queueArchiveJob(db, lc, 333, "tapePoolA", "A3", 3000);
  db.waitSubthreadsComplete();

  // Force job A1 to have maxTotalRetries=1 so it goes to the exceed path.
  // A2 and A3 keep the default maxTotalRetries=2 and go to the requeue path.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1"
                                " WHERE DISK_FILE_ID = 'diskFile-A1'");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(3u, jobs.size());

  std::vector<SchedulerDatabase::ArchiveJob*> batch;
  for (auto& job : jobs) {
    job->prepareFailTransfer("test failure");
    batch.push_back(job.get());
  }

  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // A1 exceeded total retries → stays in active queue flagged for failure report
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  // A2, A3 are requeued for another attempt
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_PENDING_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
}

// prepareFailTransfer() must write its failure reason to the FAILURE_LOG column, so that an
// operator can find why the job was retried.
TEST_P(RelationalDBTest, archiveFailTransferBatch_persistsFailureLog) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  const std::string failureReason = "distinctive-failure-sentinel-42";
  jobs.front()->prepareFailTransfer(failureReason);
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT FAILURE_LOG FROM ARCHIVE_PENDING_QUEUE WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    const auto log = rset.columnString("FAILURE_LOG");
    ASSERT_NE(std::string::npos, log.find(failureReason));
  }
}

// ===== failReportBatch tests (pgsched only) =====

// Baseline: prepareFailReport increments totalReportRetries and writes to
// REPORT_FAILURE_LOG, but does not touch TOTAL_RETRIES (transfer counters).
// Tests the requeue path (totalReportRetries=1 < maxReportRetries=2).
TEST_P(RelationalDBTest, archiveFailReportBatchRequeue) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  // prepareFailReport increments in-memory totalReportRetries (1 < default maxReportRetries=2)
  // so failReportBatch takes the requeue (IS_REPORTING reset) path.
  std::vector<SchedulerDatabase::ArchiveJob*> batch;
  jobs.front()->prepareFailReport("report failure reason");
  batch.push_back(jobs.front().get());
  mount->failReportBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // Job must remain in ARCHIVE_ACTIVE_QUEUE with IS_REPORTING=FALSE, TOTAL_REPORT_RETRIES=1.
  {
    auto stmt = conn.createStmt("SELECT TOTAL_REPORT_RETRIES, IS_REPORTING, TOTAL_RETRIES"
                                " FROM ARCHIVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("TOTAL_REPORT_RETRIES"));
    ASSERT_FALSE(rset.columnBool("IS_REPORTING"));
    // prepareFailReport must not have touched TOTAL_RETRIES (transfer counter).
    ASSERT_EQ(0u, rset.columnUint64("TOTAL_RETRIES"));
  }
  // Job must not be in ARCHIVE_FAILED_QUEUE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// When totalReportRetries reaches maxReportRetries, one transaction must move the job from
// ARCHIVE_ACTIVE_QUEUE to ARCHIVE_FAILED_QUEUE, with STATUS=ReadyForDeletion.
TEST_P(RelationalDBTest, archiveFailReportBatchExceedRetries) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  // Force maxReportRetries=1 so the first report failure immediately exhausts the budget.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_REPORT_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailReport("terminal report failure");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failReportBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // No job remains in ARCHIVE_ACTIVE_QUEUE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
  // ARCHIVE_FAILED_QUEUE holds the job one time, at ReadyForDeletion, with
  // TOTAL_REPORT_RETRIES=1. With the test on the empty active queue above, this is the rule of
  // the move. There is one row in the failed queue and no row in the active queue. A statement
  // that chains the UPDATE, the INSERT and the DELETE breaks it. PostgreSQL does not delete a
  // row that the same statement updated. The row is then in the failed queue and also in the
  // active queue, where no routine collects it.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT, MAX(TOTAL_REPORT_RETRIES) AS MAX_RR FROM "
                                "ARCHIVE_FAILED_QUEUE WHERE STATUS = 'ReadyForDeletion'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
    ASSERT_EQ(1u, rset.columnUint64("MAX_RR"));
  }
}

// ArchiveMount::failReportBatch() must sort the jobs by isRepack and by the retry counters,
// never by reportType. reportType comes from the row's STATUS at initialize() time. The fetch
// of every job here happens while STATUS is AJS_ToTransferForUser, which maps to
// NoReportRequired. A rule that made NoReportRequired terminal would therefore apply to every
// user job. It would send a temporary database failure to ARCHIVE_FAILED_QUEUE and leave the
// report-retry budget unused. This test sets reportType to NoReportRequired and asserts that
// the job returns to the queue.
TEST_P(RelationalDBTest, archiveFailReportBatch_reportTypeIgnoredForUserBucketing) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  // Already NoReportRequired as fetched (see comment above). Set explicitly so the test does not
  // depend on that fetch-time detail to make its point.
  jobs.front()->reportType = SchedulerDatabase::ArchiveJob::ReportType::NoReportRequired;
  jobs.front()->prepareFailReport("report failure under budget despite NoReportRequired");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failReportBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // Requeued, not failed out: totalReportRetries=1 is under the default maxReportRetries=2.
  {
    auto stmt = conn.createStmt("SELECT TOTAL_REPORT_RETRIES, IS_REPORTING FROM ARCHIVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("TOTAL_REPORT_RETRIES"));
    ASSERT_FALSE(rset.columnBool("IS_REPORTING"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// A single failReportBatch call may contain a mix of jobs: some exceed their report
// retry budget (→ ARCHIVE_FAILED_QUEUE) and some are merely requeued (→ IS_REPORTING=FALSE).
// Verify the SQL correctly routes them into the two paths within one transaction.
TEST_P(RelationalDBTest, archiveFailReportBatchMixed) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  queueArchiveJob(db, lc, 222, "tapePoolA", "A2", 2000);
  queueArchiveJob(db, lc, 333, "tapePoolA", "A3", 3000);
  db.waitSubthreadsComplete();

  // A1 gets maxReportRetries=1 so one failure exhausts the budget → exceed path.
  // A2 and A3 keep the default maxReportRetries=2 → requeue path.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_REPORT_RETRIES = 1"
                                " WHERE DISK_FILE_ID = 'diskFile-A1'");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(3u, jobs.size());

  std::vector<SchedulerDatabase::ArchiveJob*> batch;
  for (auto& job : jobs) {
    job->prepareFailReport("report failure");
    batch.push_back(job.get());
  }
  mount->failReportBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // A1 exceeded report retries → moved to ARCHIVE_FAILED_QUEUE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  // A2, A3 have retries left → still in ARCHIVE_ACTIVE_QUEUE with IS_REPORTING=FALSE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE WHERE IS_REPORTING = FALSE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
}

// One copy of a multi-copy archive request has no more report retries.
// failReportBatchExceedRetries() must move every copy of that request to ARCHIVE_FAILED_QUEUE,
// in one transaction.
TEST_P(RelationalDBTest, archiveFailReportBatchExceedRetries_multiCopy) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  // One 2-copy request: both copies go to tapePoolA.
  queueMultiCopyArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  // Force maxReportRetries=1 so the first report failure immediately exceeds the limit.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_REPORT_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // Fail the first copy only (totalReportRetries=1 = maxReportRetries=1, the exceed path).
  // req_job_count=2, so failReportBatchExceedRetries() matches by ARCHIVE_REQUEST_ID and must
  // move both copies to ARCHIVE_FAILED_QUEUE.
  auto& failedJob = jobs.front();
  failedJob->prepareFailReport("report failure");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {failedJob.get()};
  mount->failReportBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // ARCHIVE_FAILED_QUEUE holds both copies.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  // No job must remain in ARCHIVE_ACTIVE_QUEUE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// prepareFailReport() must write its failure reason to the REPORT_FAILURE_LOG column, so that
// an operator can find why the report was retried.
TEST_P(RelationalDBTest, archiveFailReportBatch_persistsReportFailureLog) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueArchiveJob(db, lc, 111, "tapePoolA", "A1", 1000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "TAPE001";
  tape.tapePool = "tapePoolA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  const std::string failureReason = "distinctive-report-failure-sentinel-99";
  jobs.front()->prepareFailReport(failureReason);
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  // requeue path (maxReportRetries=2, totalReportRetries=1 after prepareFailReport)
  mount->failReportBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt =
      conn.createStmt("SELECT REPORT_FAILURE_LOG, FAILURE_LOG FROM ARCHIVE_ACTIVE_QUEUE WHERE IS_REPORTING = FALSE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    const auto reportLog = rset.columnString("REPORT_FAILURE_LOG");
    ASSERT_NE(std::string::npos, reportLog.find(failureReason))
      << "REPORT_FAILURE_LOG does not contain the expected failure reason: " << reportLog;
    // prepareFailReport() writes REPORT_FAILURE_LOG only. The report failure reason must not
    // reach FAILURE_LOG, which holds the transfer log. FAILURE_LOG is never NULL here: the schema
    // declares it TEXT DEFAULT '', so every INSERT that omits the column stores ''. That default
    // also keeps requeueJobBatch()'s FAILURE_LOG || ... append from producing NULL. The check is
    // therefore on the content, not on NULL.
    const auto transferLog = rset.columnOptionalString("FAILURE_LOG");
    if (transferLog.has_value()) {
      ASSERT_EQ(std::string::npos, transferLog->find(failureReason))
        << "FAILURE_LOG was unexpectedly written by prepareFailReport: " << *transferLog;
    }
  }
}

// Helper: put a retrieve job into RJS_ToReportToUserForFailure status in RETRIEVE_ACTIVE_QUEUE
// and return the jobs batch ready for report-failure testing.
// maxReportRetriesOverride: if set, overrides MAX_REPORT_RETRIES in RETRIEVE_PENDING_QUEUE before
// getNextJobBatch moves rows to the active queue, so the in-memory value matches the DB.
static std::list<std::unique_ptr<cta::SchedulerDatabase::RetrieveJob>>
setupRetrieveJobForReportFailureTesting(cta::RelationalDBTestWrapper& db,
                                        cta::log::LogContext& lc,
                                        uint64_t archiveFileId = 333,
                                        std::optional<uint32_t> maxReportRetriesOverride = std::nullopt) {
  using namespace cta;
  queueRetrieveJob(db, lc, archiveFileId, "vidA", "A1", 3000);
  db.waitSubthreadsComplete();

  // Force exceed-retries-on-first-transfer-failure so the job reaches ToReportToUserForFailure
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE RETRIEVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }
  if (maxReportRetriesOverride.has_value()) {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE RETRIEVE_PENDING_QUEUE SET MAX_REPORT_RETRIES = :V");
    stmt.bindUint32(":V", maxReportRetriesOverride.value());
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "loglib", "host");
  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  for (auto& job : jobs) {
    job->prepareFailTransfer("initial transfer failure");
  }
  std::vector<SchedulerDatabase::RetrieveJob*> transferBatch;
  for (auto& job : jobs) {
    transferBatch.push_back(job.get());
  }
  mount->failTransferBatch(transferBatch, lc);
  // Job is now RJS_ToReportToUserForFailure in RETRIEVE_ACTIVE_QUEUE

  auto reportJobs = db.getNextRetrieveJobsToReportBatch(10, lc);
  return reportJobs;
}

// When totalReportRetries is below maxReportRetries, the job must stay in
// RETRIEVE_ACTIVE_QUEUE with IS_REPORTING=FALSE (requeue path).
TEST_P(RelationalDBTest, retrieveFailReportBatchRequeue) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  auto reportJobs = setupRetrieveJobForReportFailureTesting(db, lc);
  ASSERT_EQ(1u, reportJobs.size());

  // prepareFailReport increments totalReportRetries to 1 (default maxReportRetries=2 → requeue path)
  reportJobs.front()->prepareFailReport("report failure reason");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {reportJobs.front().get()};
  db.failRetrieveJobBatchReport(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // Job must remain in RETRIEVE_ACTIVE_QUEUE with IS_REPORTING=FALSE, TOTAL_REPORT_RETRIES=1.
  {
    auto stmt = conn.createStmt("SELECT TOTAL_REPORT_RETRIES, IS_REPORTING, TOTAL_RETRIES"
                                " FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("TOTAL_REPORT_RETRIES"));
    ASSERT_FALSE(rset.columnBool("IS_REPORTING"));
    // prepareFailReport must not have touched TOTAL_RETRIES (transfer counter).
    ASSERT_EQ(1u, rset.columnUint64("TOTAL_RETRIES"));
  }
  // Job must not be in RETRIEVE_FAILED_QUEUE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// When totalReportRetries reaches maxReportRetries, one transaction must move the job from
// RETRIEVE_ACTIVE_QUEUE to RETRIEVE_FAILED_QUEUE.
TEST_P(RelationalDBTest, retrieveFailReportBatchExceedRetries) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  // maxReportRetries=1: set in RETRIEVE_PENDING_QUEUE before getNextJobBatch so the in-memory
  // value loaded by getNextRetrieveJobsToReportBatch is 1 → first report failure exhausts it.
  auto reportJobs = setupRetrieveJobForReportFailureTesting(db, lc, 333, 1);
  ASSERT_EQ(1u, reportJobs.size());

  reportJobs.front()->prepareFailReport("terminal report failure");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {reportJobs.front().get()};
  db.failRetrieveJobBatchReport(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // No job remains in RETRIEVE_ACTIVE_QUEUE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
  // The job is in RETRIEVE_FAILED_QUEUE with TOTAL_REPORT_RETRIES=1 and STATUS =
  // ReadyForDeletion. failReportBatchExceedRetries() writes that status before the move, and
  // STATUS is the column that `cta-admin failedrequest ls` shows.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT, MAX(TOTAL_REPORT_RETRIES) AS MAX_RR FROM "
                                "RETRIEVE_FAILED_QUEUE WHERE STATUS = 'ReadyForDeletion'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
    ASSERT_EQ(1u, rset.columnUint64("MAX_RR"));
  }
}

// A job with reportType=NoReportRequired is treated like one out of retries: it moves to
// RETRIEVE_FAILED_QUEUE however many report retries are left.
TEST_P(RelationalDBTest, retrieveFailReportBatch_noReportRequired) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  auto reportJobs = setupRetrieveJobForReportFailureTesting(db, lc);
  ASSERT_EQ(1u, reportJobs.size());

  // Override reportType in memory to NoReportRequired (default maxReportRetries=2, so
  // without this override the job would take the requeue path).
  reportJobs.front()->reportType = SchedulerDatabase::RetrieveJob::ReportType::NoReportRequired;
  reportJobs.front()->prepareFailReport("no report required failure");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {reportJobs.front().get()};
  db.failRetrieveJobBatchReport(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  // The job moves to RETRIEVE_FAILED_QUEUE. No retry.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
}

// A single failRetrieveJobBatchReport call may contain a mix of jobs: some exceed their
// report retry budget (→ RETRIEVE_FAILED_QUEUE) and some are merely requeued (IS_REPORTING=FALSE).
TEST_P(RelationalDBTest, retrieveFailReportBatchMixed) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  // Queue 3 jobs on the same VID
  queueRetrieveJob(db, lc, 333, "vidA", "A1", 3000);
  queueRetrieveJob(db, lc, 334, "vidA", "A2", 3001);
  queueRetrieveJob(db, lc, 335, "vidA", "A3", 3002);
  db.waitSubthreadsComplete();

  // Force all to exceed transfer retries → all go to ToReportToUserForFailure
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE RETRIEVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }
  // A1 gets maxReportRetries=1 so one failure exhausts the budget → exceed path.
  // A2 and A3 keep the default maxReportRetries=2 → requeue path.
  // Set this in RETRIEVE_PENDING_QUEUE before getNextJobBatch() moves the rows to the active
  // queue, so that getNextRetrieveJobsToReportBatch() reads the correct value.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE RETRIEVE_PENDING_QUEUE SET MAX_REPORT_RETRIES = 1"
                                " WHERE DISK_FILE_ID = 'diskFile-A1'");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  auto mount = mountInfo->createRetrieveMount(mountInfo->potentialMounts.front(), "drive", "loglib", "host");
  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(3u, jobs.size());
  for (auto& job : jobs) {
    job->prepareFailTransfer("initial transfer failure");
  }
  std::vector<SchedulerDatabase::RetrieveJob*> transferBatch;
  for (auto& job : jobs) {
    transferBatch.push_back(job.get());
  }
  mount->failTransferBatch(transferBatch, lc);

  auto reportJobs = db.getNextRetrieveJobsToReportBatch(10, lc);
  ASSERT_EQ(3u, reportJobs.size());

  std::vector<SchedulerDatabase::RetrieveJob*> reportBatch;
  for (auto& job : reportJobs) {
    job->prepareFailReport("report failure");
    reportBatch.push_back(job.get());
  }
  db.failRetrieveJobBatchReport(reportBatch, lc);

  auto conn = db.getRelationalDB().getConn();
  // A1 exceeded report retries → moved to RETRIEVE_FAILED_QUEUE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  // A2, A3 have retries left → still in RETRIEVE_ACTIVE_QUEUE with IS_REPORTING=FALSE.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM RETRIEVE_ACTIVE_QUEUE WHERE IS_REPORTING = FALSE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
}

// prepareFailReport() must write its failure reason to the REPORT_FAILURE_LOG column, and must
// not change FAILURE_LOG, which holds the transfer log.
TEST_P(RelationalDBTest, retrieveFailReportBatch_persistsReportFailureLog) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  auto reportJobs = setupRetrieveJobForReportFailureTesting(db, lc);
  ASSERT_EQ(1u, reportJobs.size());

  const std::string failureReason = "distinctive-retrieve-report-failure-sentinel-99";
  reportJobs.front()->prepareFailReport(failureReason);
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {reportJobs.front().get()};
  // requeue path (maxReportRetries=2, totalReportRetries=1 after prepareFailReport)
  db.failRetrieveJobBatchReport(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt =
      conn.createStmt("SELECT REPORT_FAILURE_LOG, FAILURE_LOG FROM RETRIEVE_ACTIVE_QUEUE WHERE IS_REPORTING = FALSE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    const auto reportLog = rset.columnString("REPORT_FAILURE_LOG");
    ASSERT_NE(std::string::npos, reportLog.find(failureReason))
      << "REPORT_FAILURE_LOG does not contain the expected failure reason: " << reportLog;
    // The first failTransferBatch() call filled FAILURE_LOG, the transfer log. That column
    // keeps its content, and does not hold the report failure reason.
    const auto transferLog = rset.columnOptionalString("FAILURE_LOG");
    if (transferLog.has_value()) {
      ASSERT_EQ(std::string::npos, transferLog->find(failureReason))
        << "FAILURE_LOG was unexpectedly written by prepareFailReport: " << *transferLog;
    }
  }
}

// prepareFailReport() increments TOTAL_REPORT_RETRIES only, and not TOTAL_RETRIES. After one
// failTransferBatch() call and one prepareFailReport() call, the row holds TOTAL_RETRIES=1 and
// TOTAL_REPORT_RETRIES=1.
TEST_P(RelationalDBTest, retrieveFailReportBatch_totalRetriesUnchanged) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  auto reportJobs = setupRetrieveJobForReportFailureTesting(db, lc);
  ASSERT_EQ(1u, reportJobs.size());

  reportJobs.front()->prepareFailReport("report failure reason");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {reportJobs.front().get()};
  db.failRetrieveJobBatchReport(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt(
      "SELECT TOTAL_RETRIES, TOTAL_REPORT_RETRIES FROM RETRIEVE_ACTIVE_QUEUE WHERE IS_REPORTING = FALSE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    // TOTAL_RETRIES was incremented by failTransferBatch (1 transfer failure).
    ASSERT_EQ(1u, rset.columnUint64("TOTAL_RETRIES"));
    // TOTAL_REPORT_RETRIES was incremented only by prepareFailReport.
    ASSERT_EQ(1u, rset.columnUint64("TOTAL_REPORT_RETRIES"));
  }
}

}  // namespace unitTests
