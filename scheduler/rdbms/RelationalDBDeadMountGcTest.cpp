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

// Dead-mount garbage collection: the catalogue-reconciled rescue of orphaned archive jobs
// (complete-or-requeue, VID correction, under-lock revalidation), retrieve and pending-queue
// cleanup, the batch outcomes' committed-progress accounting, and heartbeat retirement. See
// docs/content/dev/internals/shared-state/scheduler-db/postgresql/garbage-collection.md.

namespace unitTests {

// Inserts a user archive job sitting in ARCHIVE_ACTIVE_QUEUE at its transfer status, owned by a
// mount, the shape a crashed mount session leaves behind for the dead-mount GC.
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

// A dead mount's archive job whose tape write already reached the catalogue must have its
// completion REPLAYED (-> AJS_ToReportToUserForSuccess, picked up by the EOS reporter), not be
// requeued for a second tape write the catalogue would reject. This drives the transactional half
// (rescueOrphanedArchiveJobs) with the catalogue verdict supplied directly: the catalogue lookup
// itself is a thin, batched getArchiveFilesItor() call that the dummy catalogue cannot serve.
TEST_P(RelationalDBTest, archiveDeadMountRescueCompletesCataloguedCopyAndRequeuesTheRest) {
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

  // Only jobCatalogued is confirmed; every other candidate requeues. There is no deferred bucket,
  // so nothing can be left idle in ACTIVE.
  const auto outcome =
    db.getRelationalDB().rescueOrphanedArchiveJobs({deadMountId}, identities, {jobCatalogued}, {}, false, lc);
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

// With a catalogue backend that cannot serve tape-file lookups (the dummy catalogue used here
// throws NotImplementedException), the dead-mount GC must fall back to the plain requeue:
// nothing can be catalogued on such a backend, so there is nothing to protect.
TEST_P(RelationalDBTest, archiveDeadMountGcWithoutCatalogueLookupStillRequeues) {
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

// The committed/selected accounting that will drive the maintd runner's sleep skipping (branch 1816): with batchSize smaller than
// the backlog, the first batch is FULL (selected == batchSize) with committed progress so the loop
// keeps going; the next batch is SHORT (selected < batchSize) which ends the drain; the final batch
// is EMPTY so the mount's heartbeat may retire. Never deferred on the happy path.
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

// A confirmed-catalogued copy of a USER MULTI-COPY request must go through the group settlement,
// not a blind status flip: with its sibling still unfinished (requeued for a fresh transfer here),
// the replayed copy parks at AJS_WaitReplicasBeforeReportingSuccessToDisk, exactly where the live
// session's own bookkeeping would have left it, and the sibling's eventual settlement resolves the
// group.
TEST_P(RelationalDBTest, archiveDeadMountRescueParksConfirmedMultiCopyUntilSiblingSettles) {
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

  const auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, false, lc);
  ASSERT_EQ(2u, identities.size());
  const auto outcome =
    db.getRelationalDB().rescueOrphanedArchiveJobs({deadMountId}, identities, {jobCatalogued}, {}, false, lc);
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
    // The unconfirmed sibling transfers again on a fresh mount; its later settlement is what
    // resolves the parked copy's group.
    auto stmt = conn.createStmt("SELECT STATUS, MOUNT_ID FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = :JOB_ID");
    stmt.bindUint64(":JOB_ID", jobSibling);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser), rset.columnString("STATUS"));
    ASSERT_FALSE(rset.columnOptionalUint64("MOUNT_ID").has_value());
  }
}

// A confirmed-catalogued REPACK copy replays through updateRepackJobSuccess(): a single-copy
// repack job settles straight to ReadyForDeletion, so the repack success sweep can collect it and
// credit the request, never a second tape write.
TEST_P(RelationalDBTest, repackArchiveDeadMountRescueReplaysCataloguedCopy) {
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

  const auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, true, lc);
  ASSERT_EQ(1u, identities.size());
  const auto outcome = db.getRelationalDB().rescueOrphanedArchiveJobs({deadMountId}, identities, {jobId}, {}, true, lc);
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

// A copy confirmed catalogued on a tape OTHER than the one the row targeted has its row VID
// corrected to the actual tape before completion, so the success sweep (which groups archived
// counts/bytes by the row VID) credits the real destination, not the never-written target.
TEST_P(RelationalDBTest, repackArchiveDeadMountRescueCorrectsVidToTheCataloguedTape) {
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

  const auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, true, lc);
  ASSERT_EQ(1u, identities.size());
  // Confirmed, but catalogued on V-ORPHAN-RPK-REAL, not the targeted V-ORPHAN-RPK-TARGET.
  const std::map<uint64_t, std::string> vidCorrections {
    {jobId, "V-ORPHAN-RPK-REAL"}
  };
  const auto outcome =
    db.getRelationalDB().rescueOrphanedArchiveJobs({deadMountId}, identities, {jobId}, vidCorrections, true, lc);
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

// A mount's heartbeat, the only dead-mount discovery record, must be retired only once the mount
// owns no more rows: the NOT EXISTS guard sees every row, locked ones included, so a
// cleanup pass that returned zero merely because rows were SKIP-LOCKED (or rolled back) cannot
// strand them. Covers both the per-mount (cleanMountLastFetchTimes) and age-based
// (cleanOldMountLastFetchTimes) retirement paths.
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

// A pending-cleanup pass whose every row is locked elsewhere returns selected == 0, not deferred:
// SKIP LOCKED makes the page look empty) and the routine then requests heartbeat retirement, so the
// SQL NOT EXISTS guard, which sees locked rows, is what keeps the heartbeat. Once the lock is
// released, the next pass recovers the job and only then may the heartbeat retire.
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

  // Next pass recovers the job (mount pin cleared); only then does the heartbeat retire.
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

// Both retention routines are batch bounded, so they must report a FULL batch while rows remain:
// that is the only signal that lets the maintd runner (branch 1816) skip the sleep and re-run them in
// the same cycle instead of deleting at most batch_size rows per cycle. Walks a backlog down to
// empty one batch at a time and checks the reported outcome at each step.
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

// Retention runs one table per batch, with one routine per table, so a table whose delete fails
// defers only its own drain. If the four tables shared one batch outcome, a single broken table
// would set deferred and throttle every healthy table to one batch per cycle, which on the daily
// maintenance cadence lets their backlog grow without bound. The failure is injected by renaming
// the retrieve table out of the way, which is safe because every test gets its own schema.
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

  // The healthy table is untouched by that failure: it reports a full batch and keeps draining.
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

// A confirmed job that changed between the catalogue read and the lock (e.g. requeued and
// re-dispatched onto a live attempt on a different tape) must NOT be settled by the stale result:
// the under-lock revalidation checks the original VID, so a row now on a different VID is skipped.
TEST_P(RelationalDBTest, archiveDeadMountRescueSkipsRedispatchedConfirmedJob) {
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
  const auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, false, lc);
  ASSERT_EQ(1u, identities.size());
  // Simulate a re-dispatch after the catalogue read: the row is now on a different tape.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_ACTIVE_QUEUE SET VID = 'V-NEW' WHERE JOB_ID = :J");
    stmt.bindUint64(":J", jobId);
    stmt.executeNonQuery();
  }
  // Rescue still believes the job is confirmed-catalogued; revalidation must drop it.
  db.getRelationalDB().rescueOrphanedArchiveJobs({deadMountId}, identities, {jobId}, {}, false, lc);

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
TEST_P(RelationalDBTest, archiveDeadMountRescueSkipsConfirmedJobOnAnotherMount) {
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
  const auto identities = db.getRelationalDB().fetchOrphanedArchiveJobIdentities({deadMountId}, 100, false, lc);
  ASSERT_EQ(1u, identities.size());
  // Re-dispatched onto a live mount (same VID, new MOUNT_ID) after the catalogue read.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE ARCHIVE_ACTIVE_QUEUE SET MOUNT_ID = :NEW WHERE JOB_ID = :J");
    stmt.bindUint64(":NEW", liveMountId);
    stmt.bindUint64(":J", jobId);
    stmt.executeNonQuery();
  }
  db.getRelationalDB().rescueOrphanedArchiveJobs({deadMountId}, identities, {jobId}, {}, false, lc);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT STATUS, MOUNT_ID FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = :J");
  stmt.bindUint64(":J", jobId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser), rset.columnString("STATUS"));
  ASSERT_EQ(liveMountId, rset.columnUint64("MOUNT_ID"));  // the live attempt is left intact
}

// The retrieve side of the dead-mount GC: no catalogue is involved (a re-read is always safe), so
// an orphaned RJS_ToTransfer row goes straight back to RETRIEVE_PENDING_QUEUE for a new mount.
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

// The pending-queue half of the dead-mount GC: a job requeued to its own (now dead) mount with
// retries left would never be claimed by anyone else, so the routine frees it by nulling MOUNT_ID.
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

// Pending-queue drain accounting: committed == selected == rows whose MOUNT_ID was cleared, so a
// full batch signals a backlog and the short/empty batch ends the drain. Mirrors the active-queue
// drain test for the MOUNT_ID-null path.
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
