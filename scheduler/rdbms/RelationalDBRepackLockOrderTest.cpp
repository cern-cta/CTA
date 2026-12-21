/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/exception/UserError.hpp"
#include "scheduler/rdbms/RelationalDBTestFixture.hpp"
#include "scheduler/rdbms/RetrieveRequest.hpp"

#include <chrono>
#include <string>
#include <thread>

// Lock-order regression tests for the repack subsystem (the report sweeps' tracking-row ordering
// and the tracking-before-destination-statistics rule), plus cancellation's functional contract and
// the rearchive routing-list guard. See
// docs/content/dev/internals/shared-state/scheduler-db/postgresql/repack-workflows.md.

namespace unitTests {

// A regression test on two connections, for the lock order of updateRepackRequestsProgress().
// A batch with several repack requests must lock their tracking rows in REPACK_REQUEST_ID
// order, with ORDER BY before FOR NO KEY UPDATE. In another order, two batches with the same
// requests deadlock, one A then B, the other B then A. Connection 1 locks the higher id,
// where a worker in the correct order comes to wait. When the worker waits, a NOWAIT probe of
// the lower id must fail, because that worker holds it. A worker in the wrong order holds
// nothing, and the probe passes. A batch that PostgreSQL ends also fails the counter checks
// below.
TEST_P(RelationalDBTest, repackProgressBatchLocksTrackingRowsInRequestIdOrder) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  // Two repack requests. REPACK_REQUEST_ID is BIGSERIAL, so the first queued gets the lower id.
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

  // The worker changes both rows and updates both tracking rows in one transaction. This is the
  // production path through updateRepackRequestsProgress(). It must wait for the higher id. The
  // catch (...) sends an unexpected exception to the counter checks below. Without it, the
  // exception leaves the thread and stops the test binary.
  std::thread worker([&db] {
    try {
      auto workerLogger = makeLogger();
      cta::log::LogContext workerLc(*workerLogger);
      db.getNextSuccessfulRetrieveRepackReportBatch(workerLc);
    } catch (...) {}
  });

  // Wait until a session blocked BY conn1 sits in a row-lock wait (no gtest assertions while the
  // thread runs and locks are held: every exit path below must still rollback and join).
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

  // Both requests credited: this would also catch a deadlock-aborted batch.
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

// The contract of a cancellation, and all that the scheduler gives. The deletion of the
// tracking row removes every queue row of the request, through the ON DELETE CASCADE foreign
// keys. The code takes no lock in a fixed order, so a cancel and a report routine on the same
// request can end in a deadlock. Both sides retry
// (docs: pgsched repack-workflows.md, "Cancellation").
TEST_P(RelationalDBTest, repackCancelDeletesTrackingAndCascadesQueueRows) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-CANCEL-CASCADE";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t requestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t activeJobId = 933001;
  constexpr uint64_t pendingJobId = 933002;
  {
    auto conn = db.getRelationalDB().getConn();
    auto activeStmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID,
        MOUNT_ID, IS_REPORTING
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 989201, 1, :STATUS, 'cancelCascadePool',
        'mountPolicy', 1, 0, 989201, 1000, 1,
        500, 500, 'root://disk/cancel-cascade-a', 'storageClass', 'V-CANCEL-CASCADE-DST',
        'cancelDiskInstance', 'df-989201', 91, FALSE
      )
    )SQL");
    activeStmt.bindUint64(":JOB_ID", activeJobId);
    activeStmt.bindUint64(":REPACK_REQUEST_ID", requestId);
    activeStmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    activeStmt.executeNonQuery();
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto pendingStmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_PENDING_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 989202, 1, :STATUS, 'cancelCascadePool',
        'mountPolicy', 1, 0, 989202, 1000, 1,
        500, 500, 'root://disk/cancel-cascade-p', 'storageClass'
      )
    )SQL");
    pendingStmt.bindUint64(":JOB_ID", pendingJobId);
    pendingStmt.bindUint64(":REPACK_REQUEST_ID", requestId);
    pendingStmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    pendingStmt.executeNonQuery();
  }

  db.getRelationalDB().cancelRepack(vid, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :ID");
    stmt.bindUint64(":ID", requestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :J");
    stmt.bindUint64(":J", activeJobId);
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

// A ',' in the name of a destination tape pool breaks the routing lists
// REPACK_REARCHIVE_COPY_NBS and REPACK_REARCHIVE_TAPE_POOLS. Those lists use commas, and
// string_to_array pairs them by position at the retrieve to archive conversion. One extra
// comma moves every later copy to the wrong pool. makeJobRow() therefore refuses such a row.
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

// The failure sweep and the success batch write the same REPACK_REQUEST_TRACKING row. For a
// successful sibling that moves with a failure, they also write the same
// REPACK_REQUEST_DESTINATION_STATISTICS row. Each path writes both tables in one statement, and
// PostgreSQL gives no order between the UPSERT_DEST data-modifying CTE and the tracking UPDATE
// of that statement. Both paths therefore lock the tracking row in a statement of their own
// first, and write the destination rows after that. This test holds the tracking row on a
// second connection while the failure sweep runs. The sweep must wait for the tracking row, and
// must hold no destination row at that moment. A sweep that writes the destination row first
// deadlocks (40P01) against a success batch. That batch holds the tracking row and waits for
// the same destination row.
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

  // Connection 1 plays the first step of a success batch under the shared lock-order rule: hold
  // the tracking row. Its backend pid identifies it as the blocker below.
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

  // The failure sweep moves the group. It must then wait for the tracking row that conn1 holds,
  // before it writes the destination row. The catch (...) sends an unexpected exception to the
  // state checks below, and keeps the test binary alive.
  std::thread worker([&db] {
    try {
      auto workerLogger = makeLogger();
      cta::log::LogContext workerLc(*workerLogger);
      db.getNextFailedArchiveRepackReportBatch(workerLc);
    } catch (...) {}
  });

  // Wait until a session blocked BY conn1 sits in a row-lock wait: same technique as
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

  // While the sweep waits for the tracking row, it must not hold the destination row. The
  // success batch holds the tracking row, as conn1 does here, and takes the destination row
  // next. NOWAIT shows that the row is free. A sweep that writes the destination row before it
  // locks the tracking row makes this probe throw lock_not_available. That is the deadlock this
  // test prevents.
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
