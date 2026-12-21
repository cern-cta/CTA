/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/RelationalDBTestFixture.hpp"
#include "scheduler/rdbms/postgres/QueueNames.hpp"

#include <chrono>
#include <string>
#include <thread>
#include <vector>

// Dead-mount garbage collection: the catalogue-reconciled recovery of orphaned archive jobs
// (complete-or-requeue, VID correction, under-lock revalidation), retrieve and pending-queue
// cleanup, the batch outcomes' committed-progress accounting, and heartbeat retirement. See
// docs/content/dev/internals/shared-state/scheduler-db/postgresql/garbage-collection.md.

namespace unitTests {

// Inserts a user archive job in ARCHIVE_ACTIVE_QUEUE, at its transfer status, with a mount as
// its owner. A mount session that crashes leaves a row in this state for the dead-mount GC.
void insertUserArchiveActiveJob(cta::rdbms::Conn& conn,
                                uint64_t jobId,
                                uint64_t mountId,
                                uint64_t archiveFileId,
                                const std::string& vid,
                                const std::string& diskFileId) {
  auto stmt = conn.createStmt(R"SQL(
    INSERT INTO ARCHIVE_ACTIVE_QUEUE (
      JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
      PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
      CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID, MOUNT_ID,
      IS_REPORTING
    ) VALUES (
      :JOB_ID, :ARCHIVE_REQUEST_ID, 1, :STATUS, 'orphanPool', 'mountPolicy',
      1, 0, :ARCHIVE_FILE_ID, 1000, 1, 500,
      500, 'root://disk/orphan', 'storageClass', :VID, 'orphanDiskInstance', :DISK_FILE_ID, :MOUNT_ID,
      FALSE
    )
  )SQL");
  stmt.bindUint64(":JOB_ID", jobId);
  stmt.bindUint64(":ARCHIVE_REQUEST_ID", archiveFileId);
  stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser));
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  stmt.bindString(":VID", vid);
  stmt.bindString(":DISK_FILE_ID", diskFileId);
  stmt.bindUint64(":MOUNT_ID", mountId);
  stmt.executeNonQuery();
}

// Records the answer of the catalogue for one candidate, the way lookupCataloguedOrphanCopies()
// does. An empty cataloguedVid means the tape the row targets.
void markCatalogued(std::vector<cta::RelationalDB::OrphanedArchiveJobIdentity>& candidates,
                    uint64_t jobId,
                    const std::string& cataloguedVid = "") {
  for (auto& candidate : candidates) {
    if (candidate.jobId == jobId) {
      candidate.cataloguedVid = cataloguedVid.empty() ? candidate.vid : cataloguedVid;
      return;
    }
  }
  throw cta::exception::Exception("In markCatalogued(): the page holds no candidate with that JOB_ID.");
}

// The tape write of this job of a dead mount reached the catalogue. The recovery must replay
// its completion, to AJS_ToReportToUserForSuccess, where the EOS reporter finds it. It must
// not requeue the job for a second tape write, which the catalogue refuses. The test calls
// the transactional part, recoverOrphanedArchiveJobs(), with the answer of the catalogue.
TEST_P(RelationalDBTest, archiveDeadMountRecoveryCompletesCataloguedCopyAndRequeuesTheRest) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 777001;
  constexpr uint64_t jobCatalogued = 910001;  // write reached the catalogue - replay completion
  constexpr uint64_t jobLost = 910002;        // not confirmed by the catalogue - requeue, never left behind
  {
    auto conn = db.getRelationalDB().getConn();
    insertUserArchiveActiveJob(conn, jobCatalogued, deadMountId, 981001, "V-ORPHAN-1", "df-981001");
    insertUserArchiveActiveJob(conn, jobLost, deadMountId, 981002, "V-ORPHAN-1", "df-981002");
  }

  // The lock-free identity fetch feeds the catalogue lookup with everything it needs.
  auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, false, lc);
  ASSERT_EQ(2u, identities.size());
  ASSERT_EQ(jobCatalogued, identities.front().jobId);
  ASSERT_EQ(981001u, identities.front().archiveFileId);
  ASSERT_EQ(1u, identities.front().copyNb);
  ASSERT_EQ("V-ORPHAN-1", identities.front().vid);

  // The catalogue confirms jobCatalogued only. Every other candidate returns to the queue.
  // There is no third bucket, so no row stays in the active queue.
  markCatalogued(identities, jobCatalogued);
  const auto outcome = db.getRelationalDB().recoverOrphanedArchiveJobs({{deadMountId}, identities, false}, lc);
  ASSERT_EQ(2u, outcome.selected);
  ASSERT_EQ(2u, outcome.committed);  // one requeued + one completion replayed
  ASSERT_FALSE(outcome.deferred);

  auto conn = db.getRelationalDB().getConn();
  {
    // Confirmed copy: completion replayed in place, reportable by the EOS reporter.
    auto stmt = conn.createStmt("SELECT STATUS, IS_REPORTING FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", jobCatalogued);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToUserForSuccess),
              rset.columnString("STATUS"));
    ASSERT_FALSE(rset.columnBool("IS_REPORTING"));
  }
  {
    // Unconfirmed copy: requeued for a fresh transfer on a new mount, never left parked in ACTIVE.
    auto stmt = conn.createStmt("SELECT STATUS, MOUNT_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", jobLost);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser), rset.columnString("STATUS"));
    ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
  }
  {
    // And it is gone from the active queue: no job lingers. (Separate scope so the previous result
    // set is closed first: one connection serves one query at a time.)
    auto activeStmt = conn.createStmt("SELECT COUNT(*) AS N FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :JOB_ID");
    activeStmt.bindUint64(":JOB_ID", jobLost);
    auto activeRset = activeStmt.executeQuery();
    ASSERT_TRUE(activeRset.next());
    ASSERT_EQ(0u, activeRset.columnUint64("N"));
  }
}

// The catalogue of the fixture holds no copy, so the whole page returns to the queue. This is
// the path of a mount that died before its first tape write.
TEST_P(RelationalDBTest, archiveDeadMountGcWithNoCataloguedCopyRequeuesThePage) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 777002;
  constexpr uint64_t jobId = 910011;
  {
    auto conn = db.getRelationalDB().getConn();
    insertUserArchiveActiveJob(conn, jobId, deadMountId, 981011, "V-ORPHAN-2", "df-981011");
  }

  const auto outcome = db.getRelationalDB().handleInactiveMountActiveQueues({deadMountId},
                                                                            100,
                                                                            cta::schedulerdb::QueueUseCase::Archive,
                                                                            lc);
  ASSERT_EQ(1u, outcome.selected);
  ASSERT_EQ(1u, outcome.committed);
  ASSERT_FALSE(outcome.deferred);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT STATUS, MOUNT_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
  stmt.bindUint64(":JOB_ID", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser), rset.columnString("STATUS"));
  ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
}

// The counts in committed and selected drive the sleep of the maintd runner (branch 1816).
// batchSize is smaller than the backlog here. The first batch is full, with selected ==
// batchSize, and it commits progress, so the loop continues. The next batch is short, with
// selected < batchSize, and the drain stops. The last batch is empty, so the heartbeat of the
// mount can go away. No batch is deferred.
TEST_P(RelationalDBTest, archiveDeadMountGcDrainsFullThenShortThenEmptyBatch) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 777055;
  const std::vector<uint64_t> jobIds = {910061, 910062, 910063};
  {
    auto conn = db.getRelationalDB().getConn();
    uint64_t archiveFileId = 986061;
    for (auto jobId : jobIds) {
      insertUserArchiveActiveJob(conn,
                                 jobId,
                                 deadMountId,
                                 archiveFileId,
                                 "V-DRAIN",
                                 "df-" + std::to_string(archiveFileId));
      ++archiveFileId;
    }
  }

  // Full batch: 2 of 3, backlog remains.
  const auto b1 =
    db.getRelationalDB().handleInactiveMountActiveQueues({deadMountId}, 2, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(2u, b1.selected);
  EXPECT_EQ(2u, b1.committed);
  EXPECT_FALSE(b1.deferred);

  // Short batch: last 1, ends the drain.
  const auto b2 =
    db.getRelationalDB().handleInactiveMountActiveQueues({deadMountId}, 2, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(1u, b2.selected);
  EXPECT_EQ(1u, b2.committed);
  EXPECT_FALSE(b2.deferred);

  // Empty, clean check: selected 0 lets the caller retire the heartbeat.
  const auto b3 =
    db.getRelationalDB().handleInactiveMountActiveQueues({deadMountId}, 2, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(0u, b3.selected);
  EXPECT_EQ(0u, b3.committed);
  EXPECT_FALSE(b3.deferred);

  // All three requeued to PENDING with the mount pin cleared.
  auto conn = db.getRelationalDB().getConn();
  for (auto jobId : jobIds) {
    auto stmt = conn.createStmt("SELECT MOUNT_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", jobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
  }
}

// A confirmed copy of a user multi-copy request must go through the group settlement, and not
// through a direct status change. Its sibling is not finished here, because the test requeues
// it for a new transfer. The replayed copy therefore parks at
// AJS_WaitReplicasBeforeReportingSuccessToDisk, where the bookkeeping of a live session also
// leaves it. The settlement of the sibling then completes the group.
TEST_P(RelationalDBTest, archiveDeadMountRecoveryParksConfirmedMultiCopyUntilSiblingSettles) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 777003;
  constexpr uint64_t jobCatalogued = 910021;
  constexpr uint64_t jobSibling = 910022;
  {
    auto conn = db.getRelationalDB().getConn();
    auto insertCopy = [&conn](uint64_t jobId, uint16_t copyNb) {
      auto stmt = conn.createStmt(R"SQL(
        INSERT INTO ARCHIVE_ACTIVE_QUEUE (
          JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
          PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
          CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID, MOUNT_ID,
          IS_REPORTING
        ) VALUES (
          :JOB_ID, 982001, 2, :STATUS, 'orphanPoolMc', 'mountPolicy',
          1, 0, 982001, 1000, :COPY_NB, 500,
          500, 'root://disk/orphan-mc', 'storageClass', 'V-ORPHAN-MC', 'orphanDiskInstance', 'df-982001', 777003,
          FALSE
        )
      )SQL");
      stmt.bindUint64(":JOB_ID", jobId);
      stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser));
      stmt.bindUint16(":COPY_NB", copyNb);
      stmt.executeNonQuery();
    };
    insertCopy(jobCatalogued, 1);
    insertCopy(jobSibling, 2);
  }

  auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, false, lc);
  ASSERT_EQ(2u, identities.size());
  markCatalogued(identities, jobCatalogued);
  const auto outcome = db.getRelationalDB().recoverOrphanedArchiveJobs({{deadMountId}, identities, false}, lc);
  ASSERT_EQ(2u, outcome.selected);
  ASSERT_GT(outcome.committed, 0u);  // the park and the requeue both committed
  ASSERT_FALSE(outcome.deferred);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT STATUS FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", jobCatalogued);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_WaitReplicasBeforeReportingSuccessToDisk),
              rset.columnString("STATUS"));
  }
  {
    // The unconfirmed sibling transfers again on a fresh mount. Its later settlement is what
    // resolves the parked copy's group.
    auto stmt = conn.createStmt("SELECT STATUS, MOUNT_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", jobSibling);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser), rset.columnString("STATUS"));
    ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
  }
}

// A confirmed repack copy replays through updateRepackJobSuccess(). A single-copy repack job
// settles at ReadyForDeletion, so the repack success sweep collects it and counts it for the
// request. There is no second tape write.
TEST_P(RelationalDBTest, repackArchiveDeadMountRecoveryReplaysCataloguedCopy) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-ORPHAN-RPK";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t deadMountId = 777004;
  constexpr uint64_t jobId = 910031;
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID,
        MOUNT_ID, IS_REPORTING
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 983001, 1, :STATUS, 'orphanPoolRpk',
        'mountPolicy', 1, 0, 983001, 1000, 1,
        500, 500, 'root://disk/orphan-rpk', 'storageClass', 'V-ORPHAN-RPK-DST', 'orphanDiskInstance', 'df-983001',
        :MOUNT_ID, FALSE
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", jobId);
    stmt.bindUint64(":REPACK_REQUEST_ID", repackRequestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.bindUint64(":MOUNT_ID", deadMountId);
    stmt.executeNonQuery();
  }

  auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, true, lc);
  ASSERT_EQ(1u, identities.size());
  markCatalogued(identities, jobId);
  const auto outcome = db.getRelationalDB().recoverOrphanedArchiveJobs({{deadMountId}, identities, true}, lc);
  ASSERT_EQ(1u, outcome.selected);
  ASSERT_GT(outcome.committed, 0u);
  ASSERT_FALSE(outcome.deferred);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT STATUS FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :JOB_ID");
  stmt.bindUint64(":JOB_ID", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::ReadyForDeletion), rset.columnString("STATUS"));
}

// The catalogue holds this copy on a tape that is not the target of the row. The recovery
// writes the real tape in the VID of the row before the completion. The success sweep groups
// the archived counts and bytes by that VID, so it counts the real destination.
TEST_P(RelationalDBTest, repackArchiveDeadMountRecoveryCorrectsVidToTheCataloguedTape) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-ORPHAN-RPK2";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t deadMountId = 777006;
  constexpr uint64_t jobId = 910036;
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        JOB_ID, REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL,
        MOUNT_POLICY, PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB,
        START_TIME, CREATION_TIME, SRC_URL, STORAGE_CLASS, VID, DISK_INSTANCE, DISK_FILE_ID,
        MOUNT_ID, IS_REPORTING
      ) VALUES (
        :JOB_ID, :REPACK_REQUEST_ID, 983002, 1, :STATUS, 'orphanPoolRpk',
        'mountPolicy', 1, 0, 983002, 1000, 1,
        500, 500, 'root://disk/orphan-rpk2', 'storageClass', 'V-ORPHAN-RPK-TARGET', 'orphanDiskInstance', 'df-983002',
        :MOUNT_ID, FALSE
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", jobId);
    stmt.bindUint64(":REPACK_REQUEST_ID", repackRequestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.bindUint64(":MOUNT_ID", deadMountId);
    stmt.executeNonQuery();
  }

  auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, true, lc);
  ASSERT_EQ(1u, identities.size());
  // Confirmed, but catalogued on V-ORPHAN-RPK-REAL, not the targeted V-ORPHAN-RPK-TARGET.
  markCatalogued(identities, jobId, "V-ORPHAN-RPK-REAL");
  const auto outcome = db.getRelationalDB().recoverOrphanedArchiveJobs({{deadMountId}, identities, true}, lc);
  ASSERT_EQ(1u, outcome.selected);
  ASSERT_GT(outcome.committed, 0u);
  ASSERT_FALSE(outcome.deferred);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT STATUS, VID FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :JOB_ID");
  stmt.bindUint64(":JOB_ID", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::ReadyForDeletion), rset.columnString("STATUS"));
  ASSERT_EQ("V-ORPHAN-RPK-REAL", rset.columnString("VID"));
}

// The heartbeat of a mount is the only record that finds a dead mount. It goes away only
// after the mount owns no row. The NOT EXISTS guard reads every row, also a locked row. A
// cleanup pass that returns zero, because SKIP LOCKED hid the rows or because it rolled back,
// therefore keeps the heartbeat. This test covers both paths, cleanMountLastFetchTimes() for
// one mount and cleanOldMountLastFetchTimes() for the age.
TEST_P(RelationalDBTest, mountHeartbeatRetiredOnlyWhenQueueEmpty) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t mountWithJob = 778001;
  constexpr uint64_t mountEmpty = 778002;
  {
    auto conn = db.getRelationalDB().getConn();
    auto hb = conn.createStmt("INSERT INTO MOUNT_QUEUE_LAST_FETCH (MOUNT_ID, LAST_UPDATE_TIME, QUEUE_TYPE) "
                              "VALUES (:M1, 1, 'ARCHIVE_ACTIVE'), (:M2, 1, 'ARCHIVE_ACTIVE')");
    hb.bindUint64(":M1", mountWithJob);
    hb.bindUint64(":M2", mountEmpty);
    hb.executeNonQuery();
    insertUserArchiveActiveJob(conn, 920001, mountWithJob, 985001, "V-HB-1", "df-985001");
  }

  auto heartbeatCount = [&](uint64_t mountId) {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM MOUNT_QUEUE_LAST_FETCH WHERE MOUNT_ID = :M");
    stmt.bindUint64(":M", mountId);
    auto rset = stmt.executeQuery();
    EXPECT_TRUE(rset.next());
    return rset.columnUint64("N");
  };

  // Per-mount retirement: the empty mount's heartbeat goes, the one that still owns a job stays.
  db.getRelationalDB().cleanMountLastFetchTimes({mountWithJob, mountEmpty},
                                                cta::schedulerdb::QueueUseCase::Archive,
                                                cta::schedulerdb::QueueStage::Active,
                                                lc);
  ASSERT_EQ(1u, heartbeatCount(mountWithJob));
  ASSERT_EQ(0u, heartbeatCount(mountEmpty));

  // Age-based retirement (deletionAge 0 = everything is "old") honours the same guard: still kept.
  // It reports nothing selected and nothing committed, so the drain stops rather than spinning on a
  // heartbeat it is never allowed to delete.
  const auto ageBased = db.getRelationalDB().cleanOldMountLastFetchTimes(0, 100, lc);
  ASSERT_EQ(1u, heartbeatCount(mountWithJob));
  EXPECT_EQ(0u, ageBased.selected);
  EXPECT_EQ(0u, ageBased.committed);
  EXPECT_FALSE(ageBased.moreToDo);
  EXPECT_FALSE(ageBased.deferred);
  EXPECT_FALSE(ageBased.hasBacklog());
}

// Another session holds every row of this pending-cleanup pass. SKIP LOCKED makes the page
// look empty, so the pass returns selected == 0 and not a deferred result. The routine then
// asks for the end of the heartbeat. The NOT EXISTS guard in the SQL reads the locked rows
// and keeps the heartbeat. After the release of the lock, the next pass recovers the job, and
// only then can the heartbeat go away.
TEST_P(RelationalDBTest, pendingCleanupSkipsLockedRowAndRecoversItNextPass) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t mountId = 778004;
  constexpr uint64_t jobId = 920006;
  {
    auto conn = db.getRelationalDB().getConn();
    auto hb = conn.createStmt("INSERT INTO MOUNT_QUEUE_LAST_FETCH (MOUNT_ID, LAST_UPDATE_TIME, QUEUE_TYPE) "
                              "VALUES (:M, 1, 'ARCHIVE_PENDING')");
    hb.bindUint64(":M", mountId);
    hb.executeNonQuery();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO ARCHIVE_PENDING_QUEUE (
        JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
        CREATION_TIME, SRC_URL, STORAGE_CLASS, MOUNT_ID
      ) VALUES (
        :JOB_ID, 985006, 1, :STATUS, 'lockedPendPool', 'mountPolicy',
        1, 0, 985006, 1000, 1, 500,
        500, 'root://disk/locked-pend', 'storageClass', :MOUNT_ID
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", jobId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser));
    stmt.bindUint64(":MOUNT_ID", mountId);
    stmt.executeNonQuery();
  }

  // Someone else holds the row (e.g. a concurrent cleanup batch).
  auto conn1 = db.getRelationalDB().getConn();
  conn1.executeNonQuery("BEGIN");
  {
    auto stmt = conn1.createStmt("SELECT JOB_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :J FOR UPDATE");
    stmt.bindUint64(":J", jobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  // The locked page looks empty, selected 0 and not deferred, and retirement is then requested...
  const auto blocked =
    db.getRelationalDB().handleInactiveMountPendingQueues({mountId}, 100, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(0u, blocked.selected);
  EXPECT_EQ(0u, blocked.committed);
  EXPECT_FALSE(blocked.deferred);
  // ...but the NOT EXISTS guard sees the locked row and keeps the heartbeat.
  db.getRelationalDB().cleanMountLastFetchTimes({mountId},
                                                cta::schedulerdb::QueueUseCase::Archive,
                                                cta::schedulerdb::QueueStage::Pending,
                                                lc);
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM MOUNT_QUEUE_LAST_FETCH WHERE MOUNT_ID = :M");
    stmt.bindUint64(":M", mountId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("N"));
  }

  conn1.rollback();

  // Next pass recovers the job (mount pin cleared). Only then does the heartbeat retire.
  const auto recovered =
    db.getRelationalDB().handleInactiveMountPendingQueues({mountId}, 100, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(1u, recovered.selected);
  EXPECT_EQ(1u, recovered.committed);
  EXPECT_FALSE(recovered.deferred);
  db.getRelationalDB().cleanMountLastFetchTimes({mountId},
                                                cta::schedulerdb::QueueUseCase::Archive,
                                                cta::schedulerdb::QueueStage::Pending,
                                                lc);
  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS N FROM MOUNT_QUEUE_LAST_FETCH WHERE MOUNT_ID = :M");
    stmt.bindUint64(":M", mountId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("N"));
  }
  auto stmt = conn.createStmt("SELECT MOUNT_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :J");
  stmt.bindUint64(":J", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
}

// DeleteOldFailedQueuesRoutine's retention boundary: a failed row older than age_for_deletion_secs
// is deleted, a fresh one is kept for the operator to inspect.
TEST_P(RelationalDBTest, oldFailedJobsAreDeletedAfterRetention) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t oldJobId = 920007;
  constexpr uint64_t freshJobId = 920008;
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO ARCHIVE_FAILED_QUEUE (
        JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
        CREATION_TIME, SRC_URL, STORAGE_CLASS, LAST_UPDATE_TIME
      ) VALUES
      (:OLD_JOB_ID, 985007, 1, :STATUS1, 'failedAgePool', 'mountPolicy',
       1, 0, 985007, 1000, 1, 500,
       500, 'root://disk/failed-old', 'storageClass', 1),
      (:FRESH_JOB_ID, 985008, 1, :STATUS2, 'failedAgePool', 'mountPolicy',
       1, 0, 985008, 1000, 1, 500,
       500, 'root://disk/failed-fresh', 'storageClass', EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT)
    )SQL");
    stmt.bindUint64(":OLD_JOB_ID", oldJobId);
    stmt.bindUint64(":FRESH_JOB_ID", freshJobId);
    stmt.bindString(":STATUS1", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToUserForFailure));
    stmt.bindString(":STATUS2", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToUserForFailure));
    stmt.executeNonQuery();
  }

  const auto outcome =
    db.getRelationalDB().deleteOldFailedQueues(3600, 100, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(1u, outcome.selected);
  EXPECT_EQ(1u, outcome.committed);
  EXPECT_FALSE(outcome.moreToDo);  // a short batch: nothing left, so the drain stops here
  EXPECT_FALSE(outcome.deferred);
  EXPECT_FALSE(outcome.hasBacklog());

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT JOB_ID FROM ARCHIVE_FAILED_QUEUE WHERE JOB_ID IN (:J1, :J2) ORDER BY JOB_ID");
  stmt.bindUint64(":J1", oldJobId);
  stmt.bindUint64(":J2", freshJobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(freshJobId, rset.columnUint64("JOB_ID"));  // the old row is gone, the fresh one kept
  ASSERT_FALSE(rset.next());
}

// Both retention routines work in batches, so they must report a full batch while rows
// remain. That report is the only signal that lets the maintd runner (branch 1816) skip the
// sleep and run them again in the same cycle. Without it, each cycle deletes at most
// batch_size rows. This test takes a backlog to empty, one batch at a time, and checks the
// result of each step.
TEST_P(RelationalDBTest, retentionRoutinesReportFullBatchesWhileBacklogRemains) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  // Three old failed jobs, and three old heartbeats owning no jobs at all.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO ARCHIVE_FAILED_QUEUE (
        JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
        CREATION_TIME, SRC_URL, STORAGE_CLASS, LAST_UPDATE_TIME
      ) VALUES
      (920101, 985101, 1, 'AJS_ToReportToUserForFailure', 'drainPool', 'mountPolicy', 1, 0, 985101, 1000, 1, 500, 500,
       'root://disk/drain-1', 'storageClass', 1),
      (920102, 985102, 1, 'AJS_ToReportToUserForFailure', 'drainPool', 'mountPolicy', 1, 0, 985102, 1000, 1, 500, 500,
       'root://disk/drain-2', 'storageClass', 1),
      (920103, 985103, 1, 'AJS_ToReportToUserForFailure', 'drainPool', 'mountPolicy', 1, 0, 985103, 1000, 1, 500, 500,
       'root://disk/drain-3', 'storageClass', 1)
    )SQL");
    stmt.executeNonQuery();
    auto hb = conn.createStmt("INSERT INTO MOUNT_QUEUE_LAST_FETCH (MOUNT_ID, LAST_UPDATE_TIME, QUEUE_TYPE) "
                              "VALUES (779101, 1, 'ARCHIVE_ACTIVE'), (779102, 1, 'ARCHIVE_ACTIVE'), "
                              "(779103, 1, 'ARCHIVE_ACTIVE')");
    hb.executeNonQuery();
  }

  // Failed-queue retention, batch size 2: full, then short, then empty.
  const auto failedFirst =
    db.getRelationalDB().deleteOldFailedQueues(3600, 2, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(2u, failedFirst.selected);
  EXPECT_EQ(2u, failedFirst.committed);
  EXPECT_TRUE(failedFirst.moreToDo);
  EXPECT_TRUE(failedFirst.hasBacklog());  // the sleep-skip signal for the maintd runner

  const auto failedSecond =
    db.getRelationalDB().deleteOldFailedQueues(3600, 2, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(1u, failedSecond.selected);
  EXPECT_EQ(1u, failedSecond.committed);
  EXPECT_TRUE(failedSecond.madeProgress());
  EXPECT_FALSE(failedSecond.moreToDo);
  EXPECT_FALSE(failedSecond.hasBacklog());  // a short batch clears the backlog

  const auto failedThird =
    db.getRelationalDB().deleteOldFailedQueues(3600, 2, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_EQ(0u, failedThird.committed);
  EXPECT_TRUE(failedThird.isCleanAndEmpty());
  EXPECT_FALSE(failedThird.hasBacklog());

  // Heartbeat retention over the same backlog shape, with deletionAge 0 so all three are eligible.
  const auto heartbeatFirst = db.getRelationalDB().cleanOldMountLastFetchTimes(0, 2, lc);
  EXPECT_EQ(2u, heartbeatFirst.selected);
  EXPECT_EQ(2u, heartbeatFirst.committed);
  EXPECT_TRUE(heartbeatFirst.moreToDo);
  EXPECT_TRUE(heartbeatFirst.hasBacklog());

  const auto heartbeatSecond = db.getRelationalDB().cleanOldMountLastFetchTimes(0, 2, lc);
  EXPECT_EQ(1u, heartbeatSecond.selected);
  EXPECT_EQ(1u, heartbeatSecond.committed);
  EXPECT_FALSE(heartbeatSecond.moreToDo);
  EXPECT_FALSE(heartbeatSecond.hasBacklog());

  const auto heartbeatThird = db.getRelationalDB().cleanOldMountLastFetchTimes(0, 2, lc);
  EXPECT_TRUE(heartbeatThird.isCleanAndEmpty());
  EXPECT_FALSE(heartbeatThird.hasBacklog());

  auto conn = db.getRelationalDB().getConn();
  {
    auto failedLeft = conn.createStmt("SELECT COUNT(*) AS N FROM ARCHIVE_FAILED_QUEUE");
    auto failedRset = failedLeft.executeQuery();
    ASSERT_TRUE(failedRset.next());
    EXPECT_EQ(0u, failedRset.columnUint64("N"));
  }
  auto hbLeft = conn.createStmt("SELECT COUNT(*) AS N FROM MOUNT_QUEUE_LAST_FETCH");
  auto hbRset = hbLeft.executeQuery();
  ASSERT_TRUE(hbRset.next());
  EXPECT_EQ(0u, hbRset.columnUint64("N"));
}

// The retention works on one table for each batch, with one routine for each table. A table
// whose delete fails therefore defers its own drain only. With one result for the four
// tables, one broken table sets the deferred flag and limits every healthy table to one batch
// for each cycle. On the daily cadence of the maintenance, their backlog then grows without
// limit. The test makes the failure with a new name for the retrieve table. That is safe,
// because every test has its own schema.
TEST_P(RelationalDBTest, aFailingRetentionTableDoesNotThrottleAHealthyOne) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO ARCHIVE_FAILED_QUEUE (
        JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
        CREATION_TIME, SRC_URL, STORAGE_CLASS, LAST_UPDATE_TIME
      ) VALUES
      (920201, 985201, 1, 'AJS_ToReportToUserForFailure', 'splitPool', 'mountPolicy', 1, 0, 985201, 1000, 1, 500, 500,
       'root://disk/split-1', 'storageClass', 1),
      (920202, 985202, 1, 'AJS_ToReportToUserForFailure', 'splitPool', 'mountPolicy', 1, 0, 985202, 1000, 1, 500, 500,
       'root://disk/split-2', 'storageClass', 1),
      (920203, 985203, 1, 'AJS_ToReportToUserForFailure', 'splitPool', 'mountPolicy', 1, 0, 985203, 1000, 1, 500, 500,
       'root://disk/split-3', 'storageClass', 1)
    )SQL");
    stmt.executeNonQuery();
    conn.createStmt("ALTER TABLE RETRIEVE_FAILED_QUEUE RENAME TO RETRIEVE_FAILED_QUEUE_HIDDEN").executeNonQuery();
  }

  // The broken table's own batch is deferred and commits nothing, so its drain ends here.
  const auto broken = db.getRelationalDB().deleteOldFailedQueues(3600, 2, cta::schedulerdb::QueueUseCase::Retrieve, lc);
  EXPECT_TRUE(broken.deferred);
  EXPECT_EQ(0u, broken.committed);
  EXPECT_FALSE(broken.moreToDo);
  EXPECT_FALSE(broken.hasBacklog());

  // That failure does not affect the healthy table. It reports a full batch and continues.
  const auto healthyFirst =
    db.getRelationalDB().deleteOldFailedQueues(3600, 2, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_FALSE(healthyFirst.deferred);
  EXPECT_EQ(2u, healthyFirst.committed);
  EXPECT_TRUE(healthyFirst.hasBacklog());

  const auto healthySecond =
    db.getRelationalDB().deleteOldFailedQueues(3600, 2, cta::schedulerdb::QueueUseCase::Archive, lc);
  EXPECT_FALSE(healthySecond.deferred);
  EXPECT_EQ(1u, healthySecond.committed);
  EXPECT_FALSE(healthySecond.hasBacklog());

  auto conn = db.getRelationalDB().getConn();
  {
    auto left = conn.createStmt("SELECT COUNT(*) AS N FROM ARCHIVE_FAILED_QUEUE");
    auto rset = left.executeQuery();
    ASSERT_TRUE(rset.next());
    EXPECT_EQ(0u, rset.columnUint64("N"));
  }
  conn.createStmt("ALTER TABLE RETRIEVE_FAILED_QUEUE_HIDDEN RENAME TO RETRIEVE_FAILED_QUEUE").executeNonQuery();
}

// A confirmed job can change between the catalogue read and the lock. A mount can requeue it
// and dispatch it again, on another tape. The recovery must not settle such a job with the old
// result. The check under the lock reads the first VID, so it leaves out a row with another
// VID.
TEST_P(RelationalDBTest, archiveDeadMountRecoverySkipsRedispatchedConfirmedJob) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 778003;
  constexpr uint64_t jobId = 920011;
  {
    auto conn = db.getRelationalDB().getConn();
    insertUserArchiveActiveJob(conn, jobId, deadMountId, 985011, "V-ORIGINAL", "df-985011");
  }
  // Reconcile at the ORIGINAL VID.
  auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, false, lc);
  ASSERT_EQ(1u, identities.size());
  // Simulate a re-dispatch after the catalogue read: the row is now on a different tape.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_ACTIVE_QUEUE SET VID = 'V-NEW' WHERE JOB_ID = :J");
    stmt.bindUint64(":J", jobId);
    stmt.executeNonQuery();
  }
  // The recovery still believes the job is confirmed-catalogued. Revalidation must drop it.
  markCatalogued(identities, jobId);
  db.getRelationalDB().recoverOrphanedArchiveJobs({{deadMountId}, identities, false}, lc);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT STATUS FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :J");
  stmt.bindUint64(":J", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  // Left untouched, not flipped to a report status: the live attempt is not settled by the stale result.
  ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser), rset.columnString("STATUS"));
}

// Variant of the above: the re-dispatch moved the job onto a DIFFERENT (live) mount. The under-lock
// revalidation's MOUNT_ID check drops it (as does the single-copy replay's own mount guard), so the
// stale confirmation never settles the live attempt.
TEST_P(RelationalDBTest, archiveDeadMountRecoverySkipsConfirmedJobOnAnotherMount) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 778004;
  constexpr uint64_t liveMountId = 778005;
  constexpr uint64_t jobId = 920021;
  {
    auto conn = db.getRelationalDB().getConn();
    insertUserArchiveActiveJob(conn, jobId, deadMountId, 985021, "V-SAME", "df-985021");
  }
  auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, false, lc);
  ASSERT_EQ(1u, identities.size());
  // Re-dispatched onto a live mount (same VID, new MOUNT_ID) after the catalogue read.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_ACTIVE_QUEUE SET MOUNT_ID = :NEW WHERE JOB_ID = :J");
    stmt.bindUint64(":NEW", liveMountId);
    stmt.bindUint64(":J", jobId);
    stmt.executeNonQuery();
  }
  markCatalogued(identities, jobId);
  db.getRelationalDB().recoverOrphanedArchiveJobs({{deadMountId}, identities, false}, lc);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT STATUS, MOUNT_ID FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :J");
  stmt.bindUint64(":J", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser), rset.columnString("STATUS"));
  ASSERT_EQ(liveMountId, rset.columnUint64("MOUNT_ID"));  // the live attempt is left intact
}

// The retrieve side of the dead-mount GC uses no catalogue, because a second read is always
// safe. An orphaned RJS_ToTransfer row therefore returns to RETRIEVE_PENDING_QUEUE for a new
// mount.
TEST_P(RelationalDBTest, retrieveDeadMountGcRequeuesTransferJobs) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 777005;
  constexpr uint64_t jobId = 910041;
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO RETRIEVE_ACTIVE_QUEUE (
        JOB_ID, RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID, SIZE_IN_BYTES,
        CREATION_TIME, START_TIME, STORAGE_CLASS, VID, MOUNT_POLICY, PRIORITY,
        MIN_RETRIEVE_REQUEST_AGE, COPY_NB, FSEQ, BLOCK_ID, MOUNT_ID, IS_REPORTING
      ) VALUES (
        :JOB_ID, 984001, 1, :STATUS, 984001, 1000,
        500, 500, :STORAGE_CLASS, 'V-ORPHAN-RETR', 'mountPolicy', 1,
        0, 1, 10, 100, :MOUNT_ID, FALSE
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", jobId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToTransfer));
    stmt.bindString(":STORAGE_CLASS", s_storageClassName);
    stmt.bindUint64(":MOUNT_ID", deadMountId);
    stmt.executeNonQuery();
  }

  const auto outcome = db.getRelationalDB().handleInactiveMountActiveQueues({deadMountId},
                                                                            100,
                                                                            cta::schedulerdb::QueueUseCase::Retrieve,
                                                                            lc);
  ASSERT_EQ(1u, outcome.selected);
  ASSERT_EQ(1u, outcome.committed);
  ASSERT_FALSE(outcome.deferred);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT STATUS, MOUNT_ID FROM RETRIEVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
  stmt.bindUint64(":JOB_ID", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToTransfer), rset.columnString("STATUS"));
  ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
}

// The pending-queue part of the dead-mount GC. A job that returned to the queue with its own
// mount, and with retries left, waits for a mount that is now dead. No other mount claims it,
// so the routine clears its MOUNT_ID.
TEST_P(RelationalDBTest, archiveDeadMountGcPendingQueueReleasesMountPinnedJobs) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 777006;
  constexpr uint64_t jobId = 910051;
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO ARCHIVE_PENDING_QUEUE (
        JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
        CREATION_TIME, SRC_URL, STORAGE_CLASS, MOUNT_ID
      ) VALUES (
        :JOB_ID, 985001, 1, :STATUS, 'orphanPoolPend', 'mountPolicy',
        1, 0, 985001, 1000, 1, 500,
        500, 'root://disk/orphan-pend', 'storageClass', :MOUNT_ID
      )
    )SQL");
    stmt.bindUint64(":JOB_ID", jobId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser));
    stmt.bindUint64(":MOUNT_ID", deadMountId);
    stmt.executeNonQuery();
  }

  const auto outcome = db.getRelationalDB().handleInactiveMountPendingQueues({deadMountId},
                                                                             100,
                                                                             cta::schedulerdb::QueueUseCase::Archive,
                                                                             lc);
  ASSERT_EQ(1u, outcome.selected);
  ASSERT_EQ(1u, outcome.committed);
  ASSERT_FALSE(outcome.deferred);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT MOUNT_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
  stmt.bindUint64(":JOB_ID", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
}

// The counts of the pending-queue drain. committed and selected both hold the number of rows
// whose MOUNT_ID the routine cleared. A full batch therefore means that more work waits, and
// a short batch or an empty batch ends the drain. This test is the pending-queue version of
// the active-queue drain test.
TEST_P(RelationalDBTest, archivePendingDeadMountGcDrainsFullThenShortThenEmptyBatch) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  constexpr uint64_t deadMountId = 777066;
  const std::vector<uint64_t> jobIds = {910071, 910072, 910073};
  {
    auto conn = db.getRelationalDB().getConn();
    uint64_t archiveFileId = 987071;
    for (auto jobId : jobIds) {
      auto stmt = conn.createStmt(R"SQL(
        INSERT INTO ARCHIVE_PENDING_QUEUE (
          JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
          PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
          CREATION_TIME, SRC_URL, STORAGE_CLASS, MOUNT_ID
        ) VALUES (
          :JOB_ID, :ARCHIVE_REQUEST_ID, 1, :STATUS, 'orphanPoolPendDrain', 'mountPolicy',
          1, 0, :ARCHIVE_FILE_ID, 1000, 1, 500,
          500, 'root://disk/orphan-pend-drain', 'storageClass', :MOUNT_ID
        )
      )SQL");
      stmt.bindUint64(":JOB_ID", jobId);
      stmt.bindUint64(":ARCHIVE_REQUEST_ID", archiveFileId);
      stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser));
      stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
      stmt.bindUint64(":MOUNT_ID", deadMountId);
      stmt.executeNonQuery();
      ++archiveFileId;
    }
  }

  const auto b1 = db.getRelationalDB().handleInactiveMountPendingQueues({deadMountId},
                                                                        2,
                                                                        cta::schedulerdb::QueueUseCase::Archive,
                                                                        lc);
  EXPECT_EQ(2u, b1.selected);
  EXPECT_EQ(2u, b1.committed);
  EXPECT_FALSE(b1.deferred);

  const auto b2 = db.getRelationalDB().handleInactiveMountPendingQueues({deadMountId},
                                                                        2,
                                                                        cta::schedulerdb::QueueUseCase::Archive,
                                                                        lc);
  EXPECT_EQ(1u, b2.selected);
  EXPECT_EQ(1u, b2.committed);
  EXPECT_FALSE(b2.deferred);

  const auto b3 = db.getRelationalDB().handleInactiveMountPendingQueues({deadMountId},
                                                                        2,
                                                                        cta::schedulerdb::QueueUseCase::Archive,
                                                                        lc);
  EXPECT_EQ(0u, b3.selected);
  EXPECT_EQ(0u, b3.committed);
  EXPECT_FALSE(b3.deferred);

  auto conn = db.getRelationalDB().getConn();
  for (auto jobId : jobIds) {
    auto stmt = conn.createStmt("SELECT MOUNT_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", jobId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
  }
}

}  // namespace unitTests
