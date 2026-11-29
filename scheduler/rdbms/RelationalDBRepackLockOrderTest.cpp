/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/exception/UserError.hpp"
#include "scheduler/rdbms/RelationalDBTestFixture.hpp"
#include "scheduler/rdbms/RetrieveRequest.hpp"

#include <atomic>
#include <chrono>
#include <string>
#include <thread>

// Two-connection lock-order regression tests for the repack subsystem: the report sweeps'
// tracking-row ordering, the tracking-before-destination-statistics rule, cancellation's
// queue-rows-before-tracking pre-lock (and its in-table canonical order), and the rearchive
// routing-list integrity guard. See
// docs/content/dev/internals/shared-state/scheduler-db/postgresql/repack-workflows.md.

namespace unitTests {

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

// Repack cancellation used to delete the TRACKING row first and only then reach the queue rows via
// the ON DELETE CASCADE - the reverse of the report sweeps' {queue rows -> tracking} order - so a
// cancel racing a sweep settling the same request could AB-BA deadlock (40P01). Cancellation now
// pre-locks the request's queue rows in the sweeps' order BEFORE deleting the parent, so it WAITS
// behind a settling sweep instead of deadlocking. Connection 1 plays the sweep: it holds a queue
// row; the cancel must block there WITHOUT holding the tracking row (probed NOWAIT), then complete
// cleanly once the "sweep" ends.
TEST_P(RelationalDBTest, repackCancelWaitsBehindSettlingSweepInsteadOfDeadlocking) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-CANCEL-LOCK";
  auto mountPolicy = makeMountPolicy(1000);
  SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                      "/repack/buffer",
                                                      common::dataStructures::RepackInfo::Type::AddCopiesOnly,
                                                      mountPolicy,
                                                      false,
                                                      10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  const uint64_t requestId = getRepackRequestId(db.getRelationalDB(), vid);

  // Two files of the SAME request whose JOB_ID order is the REVERSE of the canonical
  // (REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID) settlement order: settlement-first is the
  // lower ARCHIVE_FILE_ID but the HIGHER JOB_ID. A cancel locking by bare JOB_ID would take them
  // in reverse and AB-BA against a settlement group lock inside the table itself.
  constexpr uint64_t settlementFirstJobId = 930002;   // ARCHIVE_FILE_ID 988001
  constexpr uint64_t settlementSecondJobId = 930001;  // ARCHIVE_FILE_ID 988002
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID,
        MOUNT_ID, IS_REPORTING
      ) VALUES
      (:JOB_ID_FIRST, :REPACK_REQUEST_ID, 988001, 1, :STATUS, 'cancelLockPool',
       'mountPolicy', 1, 0, 988001, 1000, 1,
       500, 500, 'root://disk/cancel-lock-1', 'storageClass', 'V-CANCEL-LOCK-DST', 'cancelDiskInstance', 'df-988001',
       77, FALSE),
      (:JOB_ID_SECOND, :REPACK_REQUEST_ID2, 988002, 1, :STATUS2, 'cancelLockPool',
       'mountPolicy', 1, 0, 988002, 1000, 1,
       500, 500, 'root://disk/cancel-lock-2', 'storageClass', 'V-CANCEL-LOCK-DST', 'cancelDiskInstance', 'df-988002',
       77, FALSE)
    )SQL");
    stmt.bindUint64(":JOB_ID_FIRST", settlementFirstJobId);
    stmt.bindUint64(":JOB_ID_SECOND", settlementSecondJobId);
    stmt.bindUint64(":REPACK_REQUEST_ID", requestId);
    stmt.bindUint64(":REPACK_REQUEST_ID2", requestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.bindString(":STATUS2", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.executeNonQuery();
  }

  // Connection 1 holds the settlement-FIRST row, exactly where a settling sweep's group lock
  // holds it first.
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
    auto stmt = conn1.createStmt("SELECT JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :JOB_ID FOR UPDATE");
    stmt.bindUint64(":JOB_ID", settlementFirstJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  // catch (...) so an unexpected exception fails this test via the flags below instead of escaping
  // the thread and std::terminate()ing the whole test binary.
  std::atomic<bool> cancelSucceeded = false;
  std::thread canceller([&db, &vid, &cancelSucceeded] {
    try {
      auto cancelLogger = makeLogger();
      cta::log::LogContext cancelLc(*cancelLogger);
      db.getRelationalDB().cancelRepack(vid, cancelLc);
      cancelSucceeded = true;
    } catch (...) {}
  });

  // Wait until the canceller is blocked by conn1 (polled from a separate autocommit connection -
  // see repackProgressBatchLocksTrackingRowsInRequestIdOrder for why).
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

  // While the canceller waits on the settlement-first queue row it must hold NEITHER the tracking
  // row (the old tracking-first order whose cascade deadlocks against a sweep) NOR the
  // settlement-SECOND queue row (a bare-JOB_ID order would have grabbed that lower JOB_ID first -
  // the in-table AB-BA half against a settlement group lock). The NOWAIT probes throw exactly in
  // those broken cases.
  bool trackingStillFree = false;
  bool secondQueueRowStillFree = false;
  if (sawLockWait) {
    try {
      auto stmt = conn1.createStmt("SELECT REPACK_REQUEST_ID FROM REPACK_REQUEST_TRACKING "
                                   "WHERE REPACK_REQUEST_ID = :ID FOR NO KEY UPDATE NOWAIT");
      stmt.bindUint64(":ID", requestId);
      auto rset = stmt.executeQuery();
      trackingStillFree = rset.next();
    } catch (...) {
      trackingStillFree = false;  // lock_not_available: the canceller already locked tracking first
    }
    try {
      auto stmt = conn1.createStmt("SELECT JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                   "WHERE JOB_ID = :JOB_ID FOR UPDATE NOWAIT");
      stmt.bindUint64(":JOB_ID", settlementSecondJobId);
      auto rset = stmt.executeQuery();
      secondQueueRowStillFree = rset.next();
    } catch (...) {
      secondQueueRowStillFree = false;  // lock_not_available: the canceller locked by bare JOB_ID
    }
  }

  conn1.rollback();  // releases the queue row (and clears any aborted-probe state); cancel proceeds
  canceller.join();

  ASSERT_TRUE(sawLockWait);
  EXPECT_TRUE(trackingStillFree) << "cancelRepack locked the tracking row before the queue rows - "
                                    "the cascade order that AB-BA deadlocks against a settling sweep";
  EXPECT_TRUE(secondQueueRowStillFree)
    << "cancelRepack locked the active-queue rows by bare JOB_ID instead of the settlement's "
       "(REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID) order - the in-table AB-BA against a group lock";
  EXPECT_TRUE(cancelSucceeded);

  // The cancel went through: tracking row and both queue rows gone.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :ID");
    stmt.bindUint64(":ID", requestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID IN (:JOB_ID1, :JOB_ID2)");
    stmt.bindUint64(":JOB_ID1", settlementFirstJobId);
    stmt.bindUint64(":JOB_ID2", settlementSecondJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
}

// Dispatch -> cancel interleaving: a job can move BETWEEN queue tables while cancellation scans
// them (here pending -> active, exactly what a dispatch does), landing in a table cancellation has
// already locked down and leaving the new row unlocked when the cascade reaches it - the
// parent/child inversion again, if a settlement worker grabs that row meanwhile. Cancellation's
// pre-lock therefore REPEATS until the locked-row count is stable, picking up the moved row before
// the parent delete. This test drives the move while the cancel waits on the pending row and
// verifies cancellation completes cleanly with every row (including the moved one) gone.
TEST_P(RelationalDBTest, repackCancelPicksUpJobMovedToActiveWhileItWaited) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-CANCEL-MOVE";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t requestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t pendingJobId = 931001;
  constexpr uint64_t movedJobId = 931002;
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_PENDING_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 989001, 1, :STATUS, 'cancelMovePool',
        'mountPolicy', 1, 0, 989001, 1000, 1,
        500, 500, 'root://disk/cancel-move', 'storageClass'
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", pendingJobId);
    stmt.bindUint64(":REPACK_REQUEST_ID", requestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.executeNonQuery();
  }

  // Connection 1 plays the dispatch: it holds the pending row (where the cancel's pending scan will
  // wait), then moves the job to ACTIVE and commits while the cancel is blocked.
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
    auto stmt = conn1.createStmt("SELECT JOB_ID FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID FOR UPDATE");
    stmt.bindUint64(":JOB_ID", pendingJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  std::atomic<bool> cancelSucceeded = false;
  std::thread canceller([&db, &vid, &cancelSucceeded] {
    try {
      auto cancelLogger = makeLogger();
      cta::log::LogContext cancelLc(*cancelLogger);
      db.getRelationalDB().cancelRepack(vid, cancelLc);
      cancelSucceeded = true;
    } catch (...) {}
  });

  // Wait until the canceller is blocked by conn1 on the pending row.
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

  // The dispatch move, committed while the cancel waits: delete from PENDING, insert into ACTIVE.
  {
    auto stmt = conn1.createStmt("DELETE FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", pendingJobId);
    stmt.executeNonQuery();
  }
  {
    auto stmt = conn1.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID,
        MOUNT_ID, IS_REPORTING
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 989001, 1, :STATUS, 'cancelMovePool',
        'mountPolicy', 1, 0, 989001, 1000, 1,
        500, 500, 'root://disk/cancel-move', 'storageClass', 'V-CANCEL-MOVE-DST', 'cancelDiskInstance', 'df-989001',
        88, FALSE
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", movedJobId);
    stmt.bindUint64(":REPACK_REQUEST_ID", requestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.executeNonQuery();
  }
  conn1.commit();
  canceller.join();

  ASSERT_TRUE(sawLockWait);
  EXPECT_TRUE(cancelSucceeded);

  // Everything is gone: the tracking row, the (deleted) pending row and the moved active row the
  // re-pass locked before the parent delete.
  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :ID");
    stmt.bindUint64(":ID", requestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", movedJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", pendingJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
}

// Three-way dispatch -> cancel -> settlement interleaving, for the second-pass lock-order reversal:
// cancellation's first pass locks a HIGHER-sorting active row, a LOWER-sorting job lands in the
// active table afterwards, and a settlement worker locks that lower row (and would, in production,
// wait for the higher one). If cancellation's re-pass WAITED for the lower row while still holding
// the higher one, the two would deadlock (40P01) - so on finding the landed row locked it must
// instead RELEASE everything and restart from an empty lock set. The test freezes cancellation's
// first pass on a held pending row to inject the landed row deterministically, then proves the
// release: while the restarted cancel waits (ordered, so on the LOWER row first), a NOWAIT probe of
// the higher row from the settlement connection must succeed - under the old hold-and-wait re-pass
// it fails, the deadlock half re-created.
TEST_P(RelationalDBTest, repackCancelReleasesItsLocksRatherThanWaitHoldingThem) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-CANCEL-3WAY";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t requestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  // The HIGHER-sorting active row (locked by cancellation's first pass), the pending row that
  // freezes that first pass, and the LOWER-sorting active row landed mid-cancel.
  constexpr uint64_t higherActiveJobId = 932002;  // ARCHIVE_FILE_ID 989102
  constexpr uint64_t pendingJobId = 932003;       // ARCHIVE_FILE_ID 989103
  constexpr uint64_t lowerActiveJobId = 932001;   // ARCHIVE_FILE_ID 989101
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID,
        MOUNT_ID, IS_REPORTING
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 989102, 1, :STATUS, 'cancel3wayPool',
        'mountPolicy', 1, 0, 989102, 1000, 1,
        500, 500, 'root://disk/cancel-3way-h', 'storageClass', 'V-CANCEL-3WAY-DST', 'cancelDiskInstance',
        'df-989102', 90, FALSE
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", higherActiveJobId);
    stmt.bindUint64(":REPACK_REQUEST_ID", requestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.executeNonQuery();
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_PENDING_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 989103, 1, :STATUS, 'cancel3wayPool',
        'mountPolicy', 1, 0, 989103, 1000, 1,
        500, 500, 'root://disk/cancel-3way-p', 'storageClass'
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", pendingJobId);
    stmt.bindUint64(":REPACK_REQUEST_ID", requestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.executeNonQuery();
  }

  // Connection 1 freezes cancellation's FIRST pass: the active scan locks the higher row, then the
  // pending scan blocks here.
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
    auto stmt = conn1.createStmt("SELECT JOB_ID FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID FOR UPDATE");
    stmt.bindUint64(":JOB_ID", pendingJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  std::atomic<bool> cancelSucceeded = false;
  std::thread canceller([&db, &vid, &cancelSucceeded] {
    try {
      auto cancelLogger = makeLogger();
      cta::log::LogContext cancelLc(*cancelLogger);
      db.getRelationalDB().cancelRepack(vid, cancelLc);
      cancelSucceeded = true;
    } catch (...) {}
  });

  auto waitForBlockBy = [&db](uint64_t blockerPid) {
    bool sawLockWait = false;
    auto pollConn = db.getRelationalDB().getConn();
    for (int i = 0; i < 100 && !sawLockWait; i++) {
      auto stmt = pollConn.createStmt("SELECT COUNT(*) AS C FROM PG_STAT_ACTIVITY "
                                      "WHERE WAIT_EVENT_TYPE = 'Lock' "
                                      "AND CAST(:BLOCKER_PID AS INTEGER) = ANY(PG_BLOCKING_PIDS(PID))");
      stmt.bindUint64(":BLOCKER_PID", blockerPid);
      auto rset = stmt.executeQuery();
      rset.next();
      sawLockWait = rset.columnUint64("C") > 0;
      if (!sawLockWait) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    }
    return sawLockWait;
  };
  const bool cancelFrozeOnPending = waitForBlockBy(conn1Pid);

  // DISPATCH lands the lower-sorting row (committed), and the SETTLEMENT worker locks it.
  auto conn2 = db.getRelationalDB().getConn();
  {
    auto stmt = conn2.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID,
        MOUNT_ID, IS_REPORTING
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 989101, 1, :STATUS, 'cancel3wayPool',
        'mountPolicy', 1, 0, 989101, 1000, 1,
        500, 500, 'root://disk/cancel-3way-l', 'storageClass', 'V-CANCEL-3WAY-DST', 'cancelDiskInstance',
        'df-989101', 90, FALSE
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", lowerActiveJobId);
    stmt.bindUint64(":REPACK_REQUEST_ID", requestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.executeNonQuery();
  }
  conn2.executeNonQuery("BEGIN");
  uint64_t conn2Pid = 0;
  {
    auto stmt = conn2.createStmt("SELECT PG_BACKEND_PID() AS PID");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    conn2Pid = rset.columnUint64("PID");
  }
  {
    auto stmt = conn2.createStmt("SELECT JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :JOB_ID FOR UPDATE");
    stmt.bindUint64(":JOB_ID", lowerActiveJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  // Unfreeze the first pass. Cancellation's verification pass now finds the landed lower row locked
  // by the "settlement": it must release EVERYTHING and restart, ending up waiting (ordered, so on
  // the lower row first) while holding nothing.
  conn1.rollback();
  const bool cancelWaitsOnSettlement = waitForBlockBy(conn2Pid);

  // The deadlock-shape probe: the settlement side can still take the HIGHER row. Under a
  // hold-and-wait re-pass the canceller would still hold it here, this NOWAIT would throw, and the
  // settlement's own wait for it would complete the cycle.
  bool higherRowStillFree = false;
  if (cancelWaitsOnSettlement) {
    try {
      auto stmt = conn2.createStmt("SELECT JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                   "WHERE JOB_ID = :JOB_ID FOR UPDATE NOWAIT");
      stmt.bindUint64(":JOB_ID", higherActiveJobId);
      auto rset = stmt.executeQuery();
      higherRowStillFree = rset.next();
    } catch (...) {
      higherRowStillFree = false;  // lock_not_available: the canceller kept its first-pass lock
    }
  }

  conn2.rollback();  // the settlement ends; the canceller's ordered wait resumes and completes
  canceller.join();

  ASSERT_TRUE(cancelFrozeOnPending);
  ASSERT_TRUE(cancelWaitsOnSettlement);
  EXPECT_TRUE(higherRowStillFree) << "cancellation waited for a newly landed earlier-sorting row while STILL "
                                     "holding a later-sorting one - the AB-BA half against an ordered settlement";
  EXPECT_TRUE(cancelSucceeded);

  // Everything is gone: tracking, both active rows (the landed one included) and the pending row.
  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :ID");
    stmt.bindUint64(":ID", requestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                "WHERE JOB_ID IN (:J1, :J2)");
    stmt.bindUint64(":J1", lowerActiveJobId);
    stmt.bindUint64(":J2", higherActiveJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :J");
    stmt.bindUint64(":J", pendingJobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
}

// A ',' inside a destination tape pool name would corrupt the positional comma-separated
// REPACK_REARCHIVE_COPY_NBS / REPACK_REARCHIVE_TAPE_POOLS routing lists (string_to_array pairs them
// by position at retrieve->archive conversion), silently shifting every later copy onto the wrong
// pool. makeJobRow() refuses to queue such a row instead.
TEST_P(RelationalDBTest, repackRetrieveRequestRejectsDestinationPoolNameWithComma) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  auto conn = db.getRelationalDB().getConn();
  cta::schedulerdb::RetrieveRequest request(conn, lc);
  cta::schedulerdb::RetrieveRequest::RetrieveReqRepackInfo repackInfo;
  repackInfo.isRepack = true;
  repackInfo.repackRequestId = 1;
  repackInfo.copyNbsToRearchive = {2};
  repackInfo.archiveRouteMap[2] = "pool,with,commas";
  request.setRepackInfo(repackInfo);

  ASSERT_THROW(request.makeJobRow(), cta::exception::UserError);
}

// The failure sweep and the success batch both touch the same REPACK_REQUEST_TRACKING row and -
// for a swept successful sibling - the same REPACK_REQUEST_DESTINATION_STATISTICS row. PostgreSQL
// gives no ordering guarantee for the success path's UPSERT_DEST data-modifying CTE relative to
// its tracking UPDATE, so both paths take the tracking-row lock explicitly FIRST and only then
// touch destination rows. This test holds the tracking row from a second connection while the
// failure sweep runs: the sweep must block on the tracking row WITHOUT already holding the
// destination row - holding it (an upsert-first order) is exactly the AB-BA half that deadlocks
// (40P01) against a success batch holding tracking and waiting on that same destination row.
TEST_P(RelationalDBTest, repackFailureSweepTakesTrackingLockBeforeDestinationStatistics) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-DESTLOCK-SRC";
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
  const uint64_t reqId = getRepackRequestId(db.getRelationalDB(), vid);

  const std::string destVid = "V-DESTLOCK-DST";
  constexpr uint64_t archiveFileId = 995101;
  {
    auto conn = db.getRelationalDB().getConn();
    // Pre-existing destination row, so the sweep's upsert takes the ON CONFLICT DO UPDATE row
    // lock on it rather than only inserting.
    {
      auto stmt = conn.createStmt(R"SQL(
        INSERT INTO REPACK_REQUEST_DESTINATION_STATISTICS (REPACK_REQUEST_ID, VID, ARCHIVED_FILES, ARCHIVED_BYTES)
        VALUES (:REQID, :VID, 1, 1000)
      )SQL");
      stmt.bindUint64(":REQID", reqId);
      stmt.bindString(":VID", destVid);
      stmt.executeNonQuery();
    }
    // A complete mixed-outcome group, ready for the sweep: copy 1 failed terminally, copy 2
    // reached its destination tape (destVid).
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
        CREATION_TIME, SRC_URL, STORAGE_CLASS, VID
      ) VALUES
      (:REQID, :AREQID, 2, :STATUS_FAILED, 'destLockPool', 'mountPolicy', 1, 0, :AFID, 1000, 1,
       500, 500, :SRC_URL, 'storageClass', :VID_FAILED),
      (:REQID2, :AREQID2, 2, :STATUS_OK, 'destLockPool', 'mountPolicy', 1, 0, :AFID2, 1000, 2,
       500, 500, :SRC_URL2, 'storageClass', :VID_OK)
    )SQL");
    stmt.bindUint64(":REQID", reqId);
    stmt.bindUint64(":REQID2", reqId);
    stmt.bindUint64(":AREQID", archiveFileId);
    stmt.bindUint64(":AREQID2", archiveFileId);
    stmt.bindString(":STATUS_FAILED",
                    cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForFailure));
    stmt.bindString(":STATUS_OK", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForSuccess));
    stmt.bindUint64(":AFID", archiveFileId);
    stmt.bindUint64(":AFID2", archiveFileId);
    stmt.bindString(":SRC_URL", "root://disk/destlock");
    stmt.bindString(":SRC_URL2", "root://disk/destlock");
    stmt.bindString(":VID_FAILED", vid);
    stmt.bindString(":VID_OK", destVid);
    stmt.executeNonQuery();
  }

  // Connection 1 plays the success batch's first step under the shared lock-order rule: hold the
  // tracking row. Its backend pid identifies it as the blocker below.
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
    stmt.bindUint64(":ID", reqId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  // The failure sweep: moves the group, then must block on the tracking row held by conn1 before
  // it touches the destination row. catch (...) so an unexpected exception fails this test via
  // the state checks below instead of escaping the thread and std::terminate()ing the binary.
  std::thread worker([&db] {
    try {
      auto workerLogger = makeLogger();
      cta::log::LogContext workerLc(*workerLogger);
      db.getNextFailedArchiveRepackReportBatch(workerLc);
    } catch (...) {}
  });

  // Wait until a session blocked BY conn1 sits in a row-lock wait - same technique as
  // repackProgressBatchLocksTrackingRowsInRequestIdOrder above (fresh autocommit connection,
  // pg_blocking_pids scoped to our blocker).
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

  // While the sweep waits on the tracking row it must NOT already hold the destination row: the
  // success batch (which holds tracking, like conn1 here) takes it next, and NOWAIT proves it is
  // free. A sweep that upserted the destination row before locking tracking makes this probe
  // throw lock_not_available - the AB-BA deadlock this test guards against.
  bool destRowWasFree = false;
  if (sawLockWait) {
    try {
      auto stmt = conn1.createStmt("SELECT ARCHIVED_FILES FROM REPACK_REQUEST_DESTINATION_STATISTICS "
                                   "WHERE REPACK_REQUEST_ID = :ID AND VID = :VID FOR UPDATE NOWAIT");
      stmt.bindUint64(":ID", reqId);
      stmt.bindString(":VID", destVid);
      auto rset = stmt.executeQuery();
      destRowWasFree = rset.next();
    } catch (...) {
      destRowWasFree = false;
    }
  }

  conn1.rollback();  // also clears any aborted-transaction state a failed NOWAIT probe left
  worker.join();

  ASSERT_TRUE(sawLockWait);
  EXPECT_TRUE(destRowWasFree) << "the failure sweep held the destination-statistics row while waiting on the "
                                 "tracking row - destination rows must only be touched after the tracking lock";

  // The sweep then completed normally: group moved whole, counters bucketed per copy, and the
  // swept successful copy's destination credit added onto the pre-existing row (1 + 1). A
  // deadlock-aborted batch would leave all of this missing.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE WHERE ARCHIVE_FILE_ID = :AFID");
    stmt.bindUint64(":AFID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("C"));
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT ARCHIVED_FILES, FAILED_TO_ARCHIVE_FILES FROM REPACK_REQUEST_TRACKING "
                                "WHERE REPACK_REQUEST_ID = :REQID");
    stmt.bindUint64(":REQID", reqId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("ARCHIVED_FILES"));
    ASSERT_EQ(1u, rset.columnUint64("FAILED_TO_ARCHIVE_FILES"));
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT ARCHIVED_FILES, ARCHIVED_BYTES FROM REPACK_REQUEST_DESTINATION_STATISTICS "
                                "WHERE REPACK_REQUEST_ID = :REQID AND VID = :VID");
    stmt.bindUint64(":REQID", reqId);
    stmt.bindString(":VID", destVid);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("ARCHIVED_FILES"));
    ASSERT_EQ(2000u, rset.columnUint64("ARCHIVED_BYTES"));
  }
}

}  // namespace unitTests
