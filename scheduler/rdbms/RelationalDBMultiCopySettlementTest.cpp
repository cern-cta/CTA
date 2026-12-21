/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/TimingList.hpp"
#include "common/utils/Timer.hpp"
#include "scheduler/rdbms/RelationalDBTestFixture.hpp"

#include <chrono>
#include <list>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

// A copy with no more transfer retries cannot move directly to AJS_ToReportToUserForFailure
// while a sibling waits in the pending queue. No statement can settle that sibling, and an
// early report lets the request go away before the sibling runs. The copy therefore parks at
// AJS_WaitReplicasBeforeReportingFailureToDisk until the last copy settles.

namespace unitTests {

namespace {
// Collects up to `wanted` dispatched copies, with several getNextJobBatch() calls. One call can
// return fewer rows than the caller asks for. moveJobsToDbActiveQueue() selects FOR UPDATE SKIP
// LOCKED, so it skips a sibling row that a pooled connection holds, and returns that row in a
// later call. A tape server fetches in a loop for this reason. The tests do the same, so that a
// skipped row never makes a multi-copy group look smaller.
std::list<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>>
collectArchiveJobBatch(cta::SchedulerDatabase::ArchiveMount& mount, size_t wanted, cta::log::LogContext& lc) {
  std::list<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> collected;
  // One extra attempt beyond `wanted` so the last copy still has a clean pass to appear on.
  for (size_t attempt = 0; attempt < wanted + 1 && collected.size() < wanted; ++attempt) {
    auto batch = mount.getNextJobBatch(wanted - collected.size(), 1'000'000, lc);
    collected.splice(collected.end(), batch);
  }
  return collected;
}
}  // namespace

TEST_P(RelationalDBTest, archiveMultiCopyTransferFailureParksAtWaitFailureWhenSiblingStillPending) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  // One 2-copy request, both copies routed to the same tape pool.
  queueMultiCopyArchiveJob(db, lc, 994001, "tapePoolSettleA", "SETTLE-A", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-A";
  tape.tapePool = "tapePoolSettleA";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;

  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  // Fetch one of the two copies. The other one stays in ARCHIVE_PENDING_QUEUE, as if the
  // mount's task queue had space for one more file only.
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("simulated terminal transfer failure, sibling still pending");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // Parked, not terminal: the sibling isn't visible yet, so completeness can't be decided.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingFailureToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
  {
    // The undispatched sibling is untouched, still sitting in ARCHIVE_PENDING_QUEUE.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_PENDING_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }

  // flagReportingJobsByStatus() now filters on the status only, and does not test the group
  // (see getNextArchiveJobsToReportBatch()). It must not select a parked row.
  auto reportBatch = db.getNextArchiveJobsToReportBatch(10, lc);
  ASSERT_EQ(0u, reportBatch.size());
}

TEST_P(RelationalDBTest, archiveMultiCopyGroupResolvesToFailureOncePendingSiblingAlsoFails) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueMultiCopyArchiveJob(db, lc, 994002, "tapePoolSettleB", "SETTLE-B", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-B";
  tape.tapePool = "tapePoolSettleB";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");

  // The first copy fails while the second one waits in the pending queue, so it parks, as in
  // the test above.
  auto jobsA = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsA.size());
  jobsA.front()->prepareFailTransfer("first copy fails, sibling still pending");
  std::vector<SchedulerDatabase::ArchiveJob*> batchA = {jobsA.front().get()};
  mount->failTransferBatch(batchA, lc);

  // The second copy is now dispatched and also exceeds its retries.
  auto jobsB = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());
  jobsB.front()->prepareFailTransfer("second copy also fails - group now fully visible");
  std::vector<SchedulerDatabase::ArchiveJob*> batchB = {jobsB.front().get()};
  mount->failTransferBatch(batchB, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // Every copy is now present, so the whole group, including the one already parked, settles
    // to the terminal failure status together, in the second call.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingFailureToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }

  // Now that the group is complete, both rows are reportable in one pass.
  auto reportBatch = db.getNextArchiveJobsToReportBatch(10, lc);
  ASSERT_EQ(2u, reportBatch.size());
}

// The copy that waits in the pending queue when its sibling fails then transfers successfully.
// The group must still fail. A late success cannot recover a request that lost a copy.
TEST_P(RelationalDBTest, archiveMultiCopyGroupResolvesToFailureWhenPendingSiblingLaterSucceeds) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueMultiCopyArchiveJob(db, lc, 994003, "tapePoolSettleC", "SETTLE-C", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-C";
  tape.tapePool = "tapePoolSettleC";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");

  // Copy A fails while copy B waits in the pending queue, so copy A parks at the wait-failure
  // status.
  auto jobsA = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsA.size());
  jobsA.front()->prepareFailTransfer("copy A fails, copy B not dispatched yet");
  std::vector<SchedulerDatabase::ArchiveJob*> batchA = {jobsA.front().get()};
  mount->failTransferBatch(batchA, lc);

  // The test dispatches copy B after that, and its transfer succeeds. The call goes to
  // setJobBatchTransferred() of the database mount. ArchiveMount::reportJobsBatchTransferred()
  // calls the same function after a tape write and a catalogue update succeed (see
  // archiveMountHeartbeatRefreshedOnReportNotJustFetch for the same pattern).
  auto jobsB = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());
  mount->setJobBatchTransferred(jobsB, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // Both copies fail together: the one that failed, and the one that succeeded after it. No
    // row of this request stays at AJS_WaitReplicasBeforeReportingSuccessToDisk or at
    // AJS_WaitReplicasBeforeReportingFailureToDisk.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForSuccess'"
                                " OR STATUS = 'AJS_WaitReplicasBeforeReportingSuccessToDisk'"
                                " OR STATUS = 'AJS_WaitReplicasBeforeReportingFailureToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// The success side of the same check. It is also a regression check: when one copy fails, the
// statement settles a sibling that transfers at that moment. The wait status changes the
// behaviour of an undispatched sibling only.
TEST_P(RelationalDBTest, archiveMultiCopySuccessParksThenFailingSiblingSweepsBothToFailure) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueMultiCopyArchiveJob(db, lc, 994004, "tapePoolSettleD", "SETTLE-D", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-D";
  tape.tapePool = "tapePoolSettleD";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");

  // Both copies dispatched together this time: neither is left behind in ARCHIVE_PENDING_QUEUE.
  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // Copy A succeeds. Copy B is left alone, still AJS_ToTransferForUser, as if a drive were still
  // physically writing it.
  std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>> jobsA;
  jobsA.push_back(std::move(jobs.front()));
  jobs.pop_front();
  mount->setJobBatchTransferred(jobsA, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // A parks: B hasn't settled (it's still mid-transfer), so completeness isn't met yet.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingSuccessToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }

  // Copy B now exceeds its retries. failTransferBatchExceedRetries() matches by
  // ARCHIVE_REQUEST_ID with no STATUS filter, so it reaches copy A's parked row too, even though
  // copy A's own transfer already succeeded. Interrupting a still-"writing" sibling is immediate
  // and unconditional.
  jobs.front()->prepareFailTransfer("copy B fails after copy A already succeeded and parked");
  std::vector<SchedulerDatabase::ArchiveJob*> batchB = {jobs.front().get()};
  mount->failTransferBatch(batchB, lc);

  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingSuccessToDisk'"
                                " OR STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// ArchiveJobQueueRow::requeueJobBatch() runs after a session abort, from
// TapeWriteSingleThread::requeueUnprocessedTasks() and from
// MigrationReportPacker::ReportLastBatchError::execute(). It must not requeue a row that a
// sibling already settled with the request-wide UPDATE of failTransferBatchExceedRetries().
// Its test on STATUS prevents that, because the job list of the caller is sometimes out of
// date.
TEST_P(RelationalDBTest, archiveMultiCopyCrashRequeueCannotResurrectACollaterallyFailedSibling) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueMultiCopyArchiveJob(db, lc, 994005, "tapePoolSettleE", "SETTLE-E", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-E";
  tape.tapePool = "tapePoolSettleE";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");

  // Both copies dispatched together: both visible in ARCHIVE_ACTIVE_QUEUE.
  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());
  const uint64_t jobIdA = jobs.front()->jobID;

  // Copy B has no more retries. Both copies are in the active queue, so the group settles to
  // the terminal failure status at once. No sibling waits in the pending queue here. This is
  // the same case as archiveFailTransferBatchExceedRetries_multiCopy.
  jobs.back()->prepareFailTransfer("copy B fails, both copies already dispatched");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.back().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }

  // Simulate a session-level abort on copy A's drive discovering, too late, that copy A was never
  // actually attempted, exactly what TapeWriteSingleThread::requeueUnprocessedTasks() does. Its
  // job-ID list was built before copy B's failure swept copy A's row too, so it still names
  // copy A's JOB_ID.
  std::list<std::string> staleJobIds = {std::to_string(jobIdA)};
  uint64_t nrows = mount->requeueJobBatch(staleJobIds, lc);

  // The guard must reject the stale requeue: 0 rows affected, copy A's row still exactly where
  // the group settlement left it.
  ASSERT_EQ(0u, nrows);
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

// No other test covers the case where both copies of a user multi-copy request succeed. The two
// rows must move to the terminal success status together, and the reporter must find both of
// them in one pass. No copy parks at AJS_WaitReplicasBeforeReportingSuccessToDisk after its
// sibling settles.
TEST_P(RelationalDBTest, archiveMultiCopyBothCopiesSucceedTogether) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueMultiCopyArchiveJob(db, lc, 994006, "tapePoolSettleF", "SETTLE-F", 1000);
  db.waitSubthreadsComplete();

  auto mountInfo = db.getMountInfo(lc);
  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-F";
  tape.tapePool = "tapePoolSettleF";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");

  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // Both copies succeed in the same batch.
  mount->setJobBatchTransferred(jobs, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForSuccess'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingSuccessToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }

  auto reportBatch = db.getNextArchiveJobsToReportBatch(10, lc);
  ASSERT_EQ(2u, reportBatch.size());
}

// A 3-copy request. Copy A failed and parked, copy C waits in the pending queue, and copy B now
// succeeds. The group is not complete, because only A and B settled. updateMultiCopyJobSuccess()
// must park B and must not touch the row of A. An update of every row with the same
// ARCHIVE_REQUEST_ID would replace the failure of A with the success-wait status.
TEST_P(RelationalDBTest, archiveMultiCopyIncompleteGroupSuccessDoesNotEraseAParkedSiblingFailure) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueTripleCopyArchiveJob(db, lc, 994007, "tapePoolSettleG", "SETTLE-G", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-G";
  tape.tapePool = "tapePoolSettleG";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");

  // Dispatch copy A on its own, so that copies B and C stay in ARCHIVE_PENDING_QUEUE. A must
  // fail while it is the only copy of its request in the active queue.
  // failTransferBatchExceedRetries() settles by ARCHIVE_REQUEST_ID, and it would settle any
  // copy that the test dispatched with A. The test dispatches B after A parks, so that B can
  // succeed on its own.
  auto jobsA = collectArchiveJobBatch(*mount, 1, lc);
  ASSERT_EQ(1u, jobsA.size());

  // Copy A fails. present_count (1, only A visible) < REQUEST_JOB_COUNT (3), so A parks rather than
  // going straight to the terminal failure status.
  jobsA.front()->prepareFailTransfer("copy A fails, copies B and C still undispatched");
  std::vector<SchedulerDatabase::ArchiveJob*> batchA = {jobsA.front().get()};
  mount->failTransferBatch(batchA, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingFailureToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }

  // Dispatch copy B and let it succeed. The group is not complete, because C stays in the
  // pending queue and A failed. B must therefore park at the success-wait status, and must keep
  // the failure of A.
  auto jobsB = collectArchiveJobBatch(*mount, 1, lc);
  ASSERT_EQ(1u, jobsB.size());
  mount->setJobBatchTransferred(jobsB, lc);

  // A's parked failure must survive untouched: this is the regression check.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingFailureToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  // B parks at the success-wait status, not promoted (C still hasn't settled).
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingSuccessToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  // No row moved to a terminal status too early.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'"
                                " OR STATUS = 'AJS_ToReportToUserForSuccess'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// This path runs after setJobBatchTransferred() fails, so no statement tested the group. The
// user branch must therefore make the same test on the siblings as the transfer side. Without
// it, the branch moves a group to ARCHIVE_FAILED_QUEUE while a sibling waits in the pending
// queue.
TEST_P(RelationalDBTest, archiveMultiCopyReportFailureParksAtWaitFailureWhenSiblingStillPending) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueMultiCopyArchiveJob(db, lc, 994008, "tapePoolSettleH", "SETTLE-H", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_REPORT_RETRIES = 0");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());

  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-H";
  tape.tapePool = "tapePoolSettleH";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  // Fetch only one of the two copies: the other is left behind in ARCHIVE_PENDING_QUEUE,
  // undispatched, as in the transfer-failure parking test above. This time the bookkeeping write
  // itself, setJobBatchTransferred(), is what failed, so the job takes failReportBatch()'s
  // "exceed" branch instead of failTransferBatch().
  auto jobsA = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsA.size());
  jobsA.front()->prepareFailReport("simulated exhausted bookkeeping write retries, sibling still pending");
  std::vector<SchedulerDatabase::ArchiveJob*> batchA = {jobsA.front().get()};
  mount->failReportBatch(batchA, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // Parked, not swept: the sibling isn't visible yet, so completeness can't be decided.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingFailureToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_PENDING_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }

  // The test dispatches the second copy, and its bookkeeping write also has no more retries.
  // Both rows are now in the active queue. This call moves them to ARCHIVE_FAILED_QUEUE
  // together: the row that fails now, and the row that parked before.
  auto jobsB = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());
  jobsB.front()->prepareFailReport("second copy also exhausts report retries - group now fully visible");
  std::vector<SchedulerDatabase::ArchiveJob*> batchB = {jobsB.front().get()};
  mount->failReportBatch(batchB, lc);

  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_WaitReplicasBeforeReportingFailureToDisk'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// The opposite case. failArchiveJobBatchReport() receives only rows that already have a report
// status, so one transaction settled their group before this call. A sibling that is not in the
// table was reported and deleted, so a row that parks here would wait forever.
TEST_P(RelationalDBTest, archiveMultiCopyReportExceedRetriesDoesNotParkOnceGroupAlreadyDecided) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueMultiCopyArchiveJob(db, lc, 994009, "tapePoolSettleI", "SETTLE-I", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_REPORT_RETRIES = 0");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-I";
  tape.tapePool = "tapePoolSettleI";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");

  // Both copies succeed together: the group settles atomically to AJS_ToReportToUserForSuccess.
  auto jobs = collectArchiveJobBatch(*mount, 2, lc);
  ASSERT_EQ(2u, jobs.size());
  mount->setJobBatchTransferred(jobs, lc);

  // Both rows are now independently reportable.
  auto reportBatch = db.getNextArchiveJobsToReportBatch(10, lc);
  ASSERT_EQ(2u, reportBatch.size());

  // Copy A's EOS report succeeds, its row is deleted.
  std::list<SchedulerDatabase::ArchiveJob*> listA {reportBatch.front().get()};
  log::TimingList timingsA;
  cta::utils::Timer timerA;
  db.setArchiveJobBatchReported(listA, timingsA, timerA, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }

  // The EOS report of copy B fails with a report-retry budget of 0, so the job has no retry
  // left. Its sibling A is gone. prepareFailReport() runs first, as
  // Scheduler::reportArchiveJobsBatch() does before failArchiveJobBatchReport(). The row then
  // holds a real REPORT_FAILURE_LOG when the batch write runs, and not the schema default ''.
  reportBatch.back()->prepareFailReport("simulated EOS report failure for copy B");
  std::vector<SchedulerDatabase::ArchiveJob*> batchB {reportBatch.back().get()};
  db.failArchiveJobBatchReport(batchB, lc);

  {
    // Copy B must have moved straight to ARCHIVE_FAILED_QUEUE, not parked waiting for copy A.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_FAILED_QUEUE");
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

// There is no test here for the guard in updateMultiCopyJobSuccess() against a second call. A
// second call needs a second ArchiveJob for a JOB_ID that already settled. An ArchiveRdbJob
// comes from a fetched row, and getNextJobBatch() does not return a row after its status
// changes.

// The UPDATE in failReportBatchExceedRetries() covers every sibling. It must lock the group in
// the canonical (ARCHIVE_REQUEST_ID, JOB_ID) order. In another order it deadlocks against a
// settlement that holds the lower JOB_ID. Connection 1 holds the higher sibling. When the worker
// waits for it, a NOWAIT probe of the lower sibling must fail, which proves that the worker
// locked that row first. A sort of the caller's list cannot do this, because the UPDATE locks
// rows that the input does not name.
TEST_P(RelationalDBTest, archiveReportExceedRetriesLocksTheGroupInCanonicalOrder) {
  using namespace cta;

  auto logger = makeLogger();
  log::LogContext lc(*logger);
  auto& db = getDb();

  queueMultiCopyArchiveJob(db, lc, 994010, "tapePoolSettleL", "SETTLE-L", 1000);
  db.waitSubthreadsComplete();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_PENDING_QUEUE SET MAX_REPORT_RETRIES = 0");
    stmt.executeNonQuery();
  }

  auto mountInfo = db.getMountInfo(lc);
  ASSERT_EQ(1u, mountInfo->potentialMounts.size());
  catalogue::TapeForWriting tape;
  tape.vid = "V-SETTLE-L";
  tape.tapePool = "tapePoolSettleL";
  tape.mediaType = "LTO9";
  tape.vendor = "vendor";
  tape.vo = "vo";
  tape.capacityInBytes = 10ULL * 1024 * 1024 * 1024;
  auto mount = mountInfo->createArchiveMount(mountInfo->potentialMounts.front(), tape, "drive", "loglib", "host");
  ASSERT_NE(nullptr, mount);

  // The test dispatches both copies, so the whole group is in ARCHIVE_ACTIVE_QUEUE. The exceed
  // branch locks the group and then moves it.
  auto jobs = collectArchiveJobBatch(*mount, 2, lc);
  ASSERT_EQ(2u, jobs.size());
  for (auto& job : jobs) {
    job->prepareFailReport("simulated exhausted bookkeeping write retries");
  }

  uint64_t lowJobId = 0;
  uint64_t highJobId = 0;
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT JOB_ID FROM ARCHIVE_ACTIVE_QUEUE ORDER BY JOB_ID");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    lowJobId = rset.columnUint64("JOB_ID");
    ASSERT_TRUE(rset.next());
    highJobId = rset.columnUint64("JOB_ID");
    ASSERT_FALSE(rset.next());
  }

  // Connection 1 locks the higher sibling, where a worker in canonical order comes to wait.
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
    auto stmt = conn1.createStmt("SELECT JOB_ID FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :ID FOR UPDATE");
    stmt.bindUint64(":ID", highJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  // The worker runs the production exceed path over the whole batch. The catch (...) sends an
  // unexpected exception to the final checks, and the test binary continues.
  std::vector<SchedulerDatabase::ArchiveJob*> batch;
  for (auto& job : jobs) {
    batch.push_back(job.get());
  }
  std::thread worker([&mount, &batch] {
    try {
      auto workerLogger = makeLogger();
      cta::log::LogContext workerLc(*workerLogger);
      mount->failReportBatch(batch, workerLc);
    } catch (...) {}
  });

  // Wait for a session that conn1 blocks. The poll uses a separate autocommit connection,
  // because the activity views take a snapshot per transaction, and pg_blocking_pids() limits
  // the wait to this worker.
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
      auto stmt = conn1.createStmt("SELECT JOB_ID FROM ARCHIVE_ACTIVE_QUEUE "
                                   "WHERE JOB_ID = :ID FOR UPDATE NOWAIT");
      stmt.bindUint64(":ID", lowJobId);
      auto rset = stmt.executeQuery();
      rset.next();
    } catch (...) {
      probeThrew = true;  // lock_not_available: the waiting worker already holds the lower sibling
    }
  }

  conn1.rollback();  // also clears the aborted-transaction state the failed NOWAIT probe left
  worker.join();

  ASSERT_TRUE(sawLockWait);
  EXPECT_TRUE(probeThrew) << "worker waited on the higher JOB_ID without holding the lower sibling - "
                             "failReportBatchExceedRetries() is not taking the canonical group pre-lock";

  // The group was fully present, so once unblocked the sweep moves both rows to the failed queue.
  // this would also catch a deadlock-aborted batch.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("CNT"));
  }
}

}  // namespace unitTests
