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

// Covers the user archive multi-copy settlement rules documented in
// docs/content/dev/internals/shared-state/scheduler-db/postgresql/failure-handling.md under
// "Why user requests fail as a group": a copy that exceeds its transfer retries while a sibling
// has not yet been dispatched out of ARCHIVE_PENDING_QUEUE cannot be swept straight to the
// terminal AJS_ToReportToUserForFailure (nothing to force-settle the undispatched sibling with,
// and sweeping early would let it be reported and deleted before that sibling ever ran). It parks
// at AJS_WaitReplicasBeforeReportingFailureToDisk instead, mirroring the pre-existing success-side
// AJS_WaitReplicasBeforeReportingSuccessToDisk wait, until the last copy of the group settles -
// whichever way - and resolves the whole group together.

namespace unitTests {

namespace {
// Collect up to `wanted` dispatched copies across bounded getNextJobBatch() calls. A single call
// can return fewer than requested: moveJobsToDbActiveQueue() selects FOR UPDATE SKIP LOCKED, so a
// sibling row momentarily locked by a pooled connection is skipped and only surfaces on a later
// call. A real tape server fetches in a loop for exactly this reason; the tests do the same so a
// transient skip never makes a multi-copy group look smaller than it is.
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

  // Fetch only one of the two copies: the other is left behind in ARCHIVE_PENDING_QUEUE,
  // undispatched, exactly as if the mount's task queue only had room for one more file.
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
    // The undispatched sibling is untouched - still sitting in ARCHIVE_PENDING_QUEUE.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_PENDING_QUEUE"
                                " WHERE STATUS = 'AJS_ToTransferForUser'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }

  // flagReportingJobsByStatus() is a plain status filter now (no completeness check of its own,
  // see getNextArchiveJobsToReportBatch()) - a parked row must not be picked up.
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

  // First copy fails while the second is still pending - parks, as in the test above.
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
    // Every copy is now present, so the whole group - including the one already parked - settles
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

// The copy that was still pending when its sibling failed goes on to transfer successfully. The
// group must still end up failed - a late success cannot resurrect a request that already lost a
// copy.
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

  // Copy A fails while copy B is still undispatched - parks at the wait-failure status.
  auto jobsA = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsA.size());
  jobsA.front()->prepareFailTransfer("copy A fails, copy B not dispatched yet");
  std::vector<SchedulerDatabase::ArchiveJob*> batchA = {jobsA.front().get()};
  mount->failTransferBatch(batchA, lc);

  // Copy B is dispatched afterwards and its transfer succeeds - driven directly via the DB-level
  // mount's setJobBatchTransferred(), the same entry point ArchiveMount::reportJobsBatchTransferred()
  // calls after a real tape write and catalogue update both succeed (see
  // archiveMountHeartbeatRefreshedOnReportNotJustFetch for the same pattern).
  auto jobsB = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());
  mount->setJobBatchTransferred(jobsB, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // Both copies - the one that failed and the one that went on to succeed - end up failed
    // together. Neither AJS_WaitReplicasBeforeReportingSuccessToDisk nor
    // AJS_WaitReplicasBeforeReportingFailureToDisk should have any row left for this request.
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

// Symmetric check on the success side, and a regression check that a still-transferring sibling
// is still force-settled immediately when the other copy fails - the new wait status only changes
// what an undispatched sibling does, not this pre-existing behaviour (see "Why user requests fail
// as a group" in failure-handling.md).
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

  // Both copies dispatched together this time - neither is left behind in ARCHIVE_PENDING_QUEUE.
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
  // copy A's own transfer already succeeded - interrupting a still-"writing" sibling is
  // immediate and unconditional.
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

// ArchiveJobQueueRow::requeueJobBatch() - used by TapeWriteSingleThread::
// requeueUnprocessedTasks() after a session-level abort, and by MigrationReportPacker::
// ReportLastBatchError::execute() - must not resurrect a row a sibling has already collaterally
// settled via failTransferBatchExceedRetries()'s ARCHIVE_REQUEST_ID-wide UPDATE (see "Why user
// requests fail as a group" in failure-handling.md). Its STATUS guard rejects a requeue for a row
// that is no longer at the active-transfer status the caller's stale in-memory job list assumed.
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

  // Both copies dispatched together - both visible in ARCHIVE_ACTIVE_QUEUE.
  auto jobs = mount->getNextJobBatch(10, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());
  const uint64_t jobIdA = jobs.front()->jobID;

  // Copy B exceeds its retries. Both copies are present, so the group settles immediately to the
  // terminal failure status together (no pending sibling here - this is the "both already
  // dispatched" case, same as archiveFailTransferBatchExceedRetries_multiCopy).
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
  // actually attempted - exactly what TapeWriteSingleThread::requeueUnprocessedTasks() does. Its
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

// Happy path, not exercised by any existing test: both copies of a user multi-copy request
// transfer successfully. Both must resolve straight to the terminal success status together and
// be reportable in one pass - no copy should be left parked at
// AJS_WaitReplicasBeforeReportingSuccessToDisk once its sibling has also settled.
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

// A 3-copy request where one copy (A) has already failed and parked (its third sibling, C, is
// still undispatched so the group cannot be complete yet), and a second copy (B) now succeeds.
// The group is still incomplete (only A and B are settled; C is not), so updateMultiCopyJobSuccess()
// must only park B - it must not touch A's row. Touching every row sharing the ARCHIVE_REQUEST_ID
// in that case would overwrite A's recorded failure with the success-wait status, erasing it.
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

  // Dispatch copy A ALONE first - copies B and C stay in ARCHIVE_PENDING_QUEUE. A must fail while
  // it is the only copy of its request in the active queue: failTransferBatchExceedRetries()
  // settles by ARCHIVE_REQUEST_ID, so a copy already dispatched alongside A would be force-settled
  // with it. Dispatching B only after A has parked is what keeps B free to succeed independently.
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

  // Now dispatch copy B and succeed it. The group is still incomplete (C never dispatched, and A
  // already failed), so B must park at the success-wait status - and crucially must not erase A's
  // recorded failure.
  auto jobsB = collectArchiveJobBatch(*mount, 1, lc);
  ASSERT_EQ(1u, jobsB.size());
  mount->setJobBatchTransferred(jobsB, lc);

  // A's parked failure must survive untouched - this is the regression check.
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
  // Nothing has been prematurely promoted to a terminal status.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM ARCHIVE_ACTIVE_QUEUE"
                                " WHERE STATUS = 'AJS_ToReportToUserForFailure'"
                                " OR STATUS = 'AJS_ToReportToUserForSuccess'");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("CNT"));
  }
}

// ArchiveMount::failReportBatch()'s "exceed" branch for a USER job is reached when
// setJobBatchTransferred() itself failed - the row's completeness was never determined (unlike
// RelationalDB::failArchiveJobBatchReport()'s caller, which only ever sees already-complete
// groups fetched by getNextArchiveJobsToReportBatch() - see that function's own comment).
// failReportBatchExceedRetries()'s user branch must therefore run the same sibling-presence check
// failTransferBatchExceedRetries() already does, or it would sweep an incomplete group straight
// to ARCHIVE_FAILED_QUEUE while a sibling is still undispatched.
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
  // undispatched - exactly as in the transfer-failure parking test above, but this time the
  // bookkeeping WRITE itself (setJobBatchTransferred()) is what failed, routing through
  // failReportBatch()'s "exceed" branch instead of failTransferBatch().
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

  // The second copy is now dispatched and its bookkeeping write also exceeds its retries - the
  // group is now fully present, so this call sweeps both rows (the one just failing and the one
  // already parked) into ARCHIVE_FAILED_QUEUE together.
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

// failReportBatchExceedRetries()'s pending-sibling park (added for the report-failure parking fix
// above) must NOT apply once the group's outcome was already decided before this call.
// RelationalDB::failArchiveJobBatchReport() - unlike ArchiveMount::failReportBatch() - is fed only
// by getNextArchiveJobsToReportBatch(), which only ever returns rows whose STATUS is already
// AJS_ToReportToUserForSuccess/ForFailure: by the time a row gets there, its whole group was
// already settled atomically. A missing sibling row at that point means it was already reported
// and deleted, not that it is still pending - parking here would wait forever for a sibling that
// will never return.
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

  // Both copies succeed together - the group settles atomically to AJS_ToReportToUserForSuccess.
  auto jobs = collectArchiveJobBatch(*mount, 2, lc);
  ASSERT_EQ(2u, jobs.size());
  mount->setJobBatchTransferred(jobs, lc);

  // Both rows are now independently reportable.
  auto reportBatch = db.getNextArchiveJobsToReportBatch(10, lc);
  ASSERT_EQ(2u, reportBatch.size());

  // Copy A's EOS report succeeds - its row is deleted.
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

  // Copy B's EOS report keeps failing until its report-retry budget (0) is immediately exceeded -
  // the sibling (copy A) is already gone by now. prepareFailReport() is called first, exactly as
  // Scheduler::reportArchiveJobsBatch() does before failArchiveJobBatchReport() in production: it
  // records the report failure in REPORT_FAILURE_LOG, so the row carries a real log by the time
  // the batch write runs (a freshly fetched row's REPORT_FAILURE_LOG is the schema default '').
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

// updateMultiCopyJobSuccess()'s replay-demotion guard (the user-archive equivalent of the repack
// replay-demotion fix - see repackUpdateSuccessReplayDoesNotDemoteAlreadyReadyForDeletionSibling
// in RelationalDBTest.cpp) has NO regression test here: reproducing a replay needs a second,
// independently-constructed ArchiveJob object addressing the same already-settled JOB_ID, and
// ArchiveRdbJob has no public constructor that takes just a job ID - only (ConnPool&, Rset, bool)
// from a real fetched row, or (ConnPool&) empty, and RelationalDB exposes no public ConnPool&
// accessor to build one from a test. getNextJobBatch() won't refetch the row either, since its
// STATUS has already moved on. Verified instead by hand-tracing updateMultiCopyJobSuccess()'s SQL
// directly: a replayed target already at AJS_ToReportToUserForSuccess failed the same way
// updateRepackJobSuccess()'s pre-fix ReadyForDeletion replay did, by the identical mechanism (no
// STATUS guard on the target selection), and is fixed the same way (the new :STATUS_ALREADY_SUCCESS
// exclusion on the final UPDATE's WHERE, symmetric with the pre-existing :STATUS_FAILED4 one).

// Two-connection lock-order regression for failReportBatchExceedRetries()'s USER branch, the same
// probe technique as the repack tracking-row test (see RelationalDBRepackLockOrderTest.cpp): its
// group-wide UPDATE expands to every sibling by ARCHIVE_REQUEST_ID, so it must pre-lock the group
// in the canonical (ARCHIVE_REQUEST_ID, JOB_ID) order every other group toucher uses, or it can
// acquire the higher JOB_ID first and deadlock (40P01) against a concurrent settlement holding the
// lower one. Connection 1 pre-locks the HIGHER sibling; once the worker blocks there, a NOWAIT
// probe of the LOWER sibling must fail, proving the worker already holds it (canonical order).
// Sorting the caller's VALUES list could not provide this guarantee: PostgreSQL does not promise
// to lock an UPDATE's rows in input order, and the expansion locks sibling rows that are not in
// the input at all.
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

  // Both copies dispatched, so the whole group sits in ARCHIVE_ACTIVE_QUEUE and the exceed branch
  // will sweep it (group fully present) - after locking it.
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

  // Connection 1 locks the HIGHER sibling, where a canonically ordered worker comes to wait.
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

  // The worker runs the production exceed path over the whole batch. catch (...) so an unexpected
  // exception fails via the final checks instead of std::terminate()ing the test binary.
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

  // Wait for a session blocked BY conn1 (polled from a separate autocommit connection: activity
  // views snapshot per transaction, and pg_blocking_pids() scopes the wait to OUR worker).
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

  // The group was fully present, so once unblocked the sweep moves both rows to the failed queue -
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
