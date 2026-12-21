/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/RelationalDBTestFixture.hpp"

#include <algorithm>
#include <chrono>
#include <list>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>

// Tests for the life of a repack job in the scheduler database. They cover the change from a
// retrieve job to an archive job, with its routing and accounting rules. They also cover the
// transfer failures and the report failures of repack groups, for one copy and for several
// copies. The last tests cover the counts that the success and failure routines write, and
// the limit of a failed group to one request. See
// docs/content/dev/internals/shared-state/scheduler-db/postgresql/repack-workflows.md.

namespace unitTests {

TEST_P(RelationalDBTest, repackArchiveJobStartTimeIsResetWhenRetrieveJobIsTransformed) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  // The repack queue tables have a foreign key on REPACK_REQUEST_ID. The repack request must
  // therefore exist before the insert of a repack retrieve job below.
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

  // A repack tape needs hours for its retrieves. When the retrieve jobs become archive jobs,
  // they are therefore much older than every MIN_ARCHIVE_REQUEST_AGE.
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
    // The mount decision must use the age of the job in the archive queue. The views
    // ARCHIVE_QUEUE_SUMMARY and REPACK_ARCHIVE_QUEUE_SUMMARY compare MIN(START_TIME) with
    // MIN_ARCHIVE_REQUEST_AGE. A START_TIME copied from the retrieve job therefore makes a new
    // archive job old enough for a mount. The value is the time of the transformation. It is not
    // the time of the retrieve job, which is far in the past, and it is not in the future.
    // PostgreSQL rounds the EXTRACT(EPOCH ...)::BIGINT cast, so the upper limit here allows one
    // second more.
    const uint64_t startTime = rset.columnUint64("START_TIME");
    ASSERT_GE(startTime, beforeTransform);
    ASSERT_LE(startTime, afterTransform + 1);
    // CREATION_TIME is not part of the age test, and still holds the time of the first request.
    ASSERT_EQ(creationTime, rset.columnUint64("CREATION_TIME"));
  }
  // One archive job for the repacked copy (BASE_INSERT), one for the additional copy
  // (ALTERNATE_INSERT).
  ASSERT_EQ((std::list<std::string> {"tapePoolA", "tapePoolB"}), tapePools);

  // MoveAndAddCopies: the recalled copy, copy 1, is also a rearchive target, because the repack
  // moves it. The counters must therefore count it as retrieved. This is the opposite of the
  // AddCopiesOnly case, where the recalled copy is never a target. RETRIEVED_FILE_STATS must
  // count both cases.
  {
    auto stmt2 = conn.createStmt("SELECT RETRIEVED_FILES FROM REPACK_REQUEST_TRACKING WHERE VID = :VID");
    stmt2.bindString(":VID", vid);
    auto rset2 = stmt2.executeQuery();
    ASSERT_TRUE(rset2.next());
    ASSERT_EQ(1u, rset2.columnUint64("RETRIEVED_FILES"));
  }
}

// An AddCopiesOnly row never lists its recalled copy in REPACK_REARCHIVE_COPY_NBS, because
// the repack reads that copy and does not write it again. BASE_INSERT therefore runs for
// neither row below, and BASE_INSERTED_COUNT is zero for the batch. The retrieve progress
// must come from the rows. A subtraction from that zero gives a very large unsigned value,
// and the BIGINT bind fails with "value out of range for type bigint".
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

  // getRepackRequestId() is defined later in this file, so it is not yet visible here: look the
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
    // Row 1 is a file that a tape mount retrieved, so it has a MOUNT_ID.
    // Row 2 is a file that the user supplied, with MOUNT_ID NULL, which no mount read. With these
    // two rows, a count that treats row 2 as retrieved gives a very large unsigned value.
    // Each shared value needs two placeholder names, for example :REPACK_REQUEST_ID and
    // :REPACK_REQUEST_ID2. The statement parser rejects a repeated :name, also between two VALUES
    // tuples of one INSERT.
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

  // An underflowed count never reaches the assertions below: it fails this call's BIGINT bind.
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
    // Only the genuinely retrieved row (row 1) counts. The user-provided row 2 was never mounted,
    // so it must leave this counter untouched rather than shift it in either direction.
    auto stmt = conn.createStmt("SELECT RETRIEVED_FILES FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :ID");
    stmt.bindUint64(":ID", repackRequestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("RETRIEVED_FILES"));
  }
}

// Both archive copies emitted by the MoveAndAddCopies transform must carry the full group size.
// The failure sweep uses that count to collect the group after one copy fails and the other
// settles through single-job report recovery.
TEST_P(RelationalDBTest, repackRetrieveToArchiveTransformProducesCorrectRequestJobCountForMultiCopy) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-XFORM-COUNT";
  const std::string tapePoolMoved = "repackTapePoolXformMoved";
  const std::string tapePoolAdded = "repackTapePoolXformAdded";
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
  const uint64_t repackRequestId = getRepackRequestId(db.getRelationalDB(), vid);

  constexpr uint64_t archiveFileId = 990006;
  constexpr uint64_t sizeInBytes = 13000;
  {
    // Insert the finished repack retrieve job directly, in the state that
    // Scheduler::expandRepackRequest() and RetrieveRequest::insert() give it in production. Copy
    // 1 is the copy that the repack moves, and the mount read it from this VID. Copy 2 is the new
    // copy. REPACK_REARCHIVE_COPY_NBS holds both, as the comment above says.
    auto conn = db.getRelationalDB().getConn();
    // This list holds every column that transformJobBatchToArchive() writes into the archive
    // rows and that ArchiveRdbJob::initialize() reads with a NoOpt accessor. These are the disk
    // identity, the report URLs, the requester, DST_URL, CHECKSUMBLOB and the retry limits. A
    // NULL in one of them appears only when getNextJobBatch() in this test initializes the new
    // job.
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_RETRIEVE_ACTIVE_QUEUE (
        REPACK_REQUEST_ID, RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID,
        CREATION_TIME, START_TIME, STORAGE_CLASS, SIZE_IN_BYTES, VID, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_RETRIEVE_REQUEST_AGE, COPY_NB, MOUNT_ID, REPACK_REARCHIVE_COPY_NBS,
        REPACK_REARCHIVE_TAPE_POOLS,
        DISK_INSTANCE, DISK_FILE_ID, DISK_FILE_OWNER_UID, DISK_FILE_GID, DISK_FILE_PATH,
        RETRIEVE_REPORT_URL, RETRIEVE_ERROR_REPORT_URL, REQUESTER_NAME, REQUESTER_GROUP, DST_URL,
        CHECKSUMBLOB, MAX_TOTAL_RETRIES, MAX_RETRIES_WITHIN_MOUNT, TOTAL_REPORT_RETRIES,
        MAX_REPORT_RETRIES, LAST_MOUNT_WITH_FAILURE
      ) VALUES (
        :REPACK_REQUEST_ID, 778, 1, :STATUS, :ARCHIVE_FILE_ID, 500, :START_TIME, :STORAGE_CLASS,
        :SIZE_IN_BYTES, :VID, :TAPE_POOL_MOVED, 'mountPolicy', 1, 3600, 1, 42, '1,2',
        :TAPE_POOLS_REARCHIVE,
        'xformDiskInstance', 'df-990006', 9751, 9752, '/repack/path',
        'test://retrieve-report-url', 'test://retrieve-error-report-url', 'user', 'group',
        'root://disk/repack-xform',
        :CHECKSUMBLOB, 2, 2, 0, 2, 0
      )
    )SQL");
    stmt.bindUint64(":REPACK_REQUEST_ID", repackRequestId);
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToReportToRepackForSuccess));
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    stmt.bindUint64(":START_TIME", static_cast<uint64_t>(cta::utils::getCurrentEpochTime()) - 100000);
    stmt.bindString(":STORAGE_CLASS", s_storageClassName);
    stmt.bindUint64(":SIZE_IN_BYTES", sizeInBytes);
    stmt.bindString(":VID", vid);
    stmt.bindString(":TAPE_POOL_MOVED", tapePoolMoved);
    stmt.bindString(":TAPE_POOLS_REARCHIVE", tapePoolMoved + "," + tapePoolAdded);
    stmt.bindBlob(":CHECKSUMBLOB", cta::checksum::ChecksumBlob().serialize());
    stmt.executeNonQuery();
  }

  db.getNextSuccessfulRetrieveRepackReportBatch(lc);

  {
    // Both the moved copy (BASE_INSERT) and the added copy (ALTERNATE_INSERT) must carry
    // REQUEST_JOB_COUNT=2: the real total, not 1 (which an off-by-one missing the moved copy
    // would produce).
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT COPY_NB, REQUEST_JOB_COUNT, TAPE_POOL FROM REPACK_ARCHIVE_PENDING_QUEUE "
                                "WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID ORDER BY COPY_NB");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("COPY_NB"));
    ASSERT_EQ(2u, rset.columnUint64("REQUEST_JOB_COUNT"));
    ASSERT_EQ(tapePoolMoved, rset.columnString("TAPE_POOL"));
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("COPY_NB"));
    ASSERT_EQ(2u, rset.columnUint64("REQUEST_JOB_COUNT"));
    ASSERT_EQ(tapePoolAdded, rset.columnString("TAPE_POOL"));
    ASSERT_FALSE(rset.next());
  }

  // Continue into a real multi-copy failure: the moved copy's transfer permanently fails while
  // the added copy's transfer succeeds.
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE REPACK_ARCHIVE_PENDING_QUEUE SET MAX_TOTAL_RETRIES = 1");
    stmt.executeNonQuery();
  }

  auto mountMoved = createRepackArchiveMount(db, lc, tapePoolMoved, "V-XFORM-MOVED-DST");
  auto jobsMoved = mountMoved->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsMoved.size());
  // Simulate the physical transfer failing exactly as MigrationReportPacker does: accumulate via
  // prepareFailTransfer() (in-memory only), then flush through ArchiveMount::failTransferBatch().
  jobsMoved.front()->prepareFailTransfer("simulated terminal transfer failure for moved copy");
  {
    std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch {jobsMoved.front().get()};
    mountMoved->failTransferBatch(failBatch, lc);
  }

  // The transfer of the new copy succeeds. A real repack success through
  // reportJobsBatchTransferred() needs a complete tape session, as the other repack tests in
  // this file show. A direct call to prepareFailReport() and failReportBatch() on a job that
  // the test just fetched gives the same result, through the recovery path. For repack,
  // reportType is always NoReportRequired at this point (see the comment in
  // ArchiveMount::failReportBatch()). The call therefore always goes through
  // updateRepackJobSuccess(), which is a success, for every reason string.
  auto mountAdded = createRepackArchiveMount(db, lc, tapePoolAdded, "V-XFORM-ADDED-DST");
  auto jobsAdded = mountAdded->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsAdded.size());
  jobsAdded.front()->prepareFailReport("simulated scheduler bookkeeping write failure for added copy");
  {
    std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch {jobsAdded.front().get()};
    mountAdded->failReportBatch(failBatch, lc);
  }

  db.getNextFailedArchiveRepackReportBatch(lc);

  {
    // Both copies move to REPACK_ARCHIVE_FAILED_QUEUE together. The result of the group is a
    // failure, from the REQUEST_JOB_COUNT=2 that the transformation wrote.
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("C"));
  }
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
    // A group with two results. The sweep sorts each row by its own STATUS. The copy that
    // reached tape counts as archived, one file, and only the other copy counts as failed. Two
    // failures would report a copy that is on tape as lost.
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      SELECT ARCHIVED_FILES, ARCHIVED_BYTES, FAILED_TO_ARCHIVE_FILES, FAILED_TO_ARCHIVE_BYTES
      FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :REQID
    )SQL");
    stmt.bindUint64(":REQID", repackRequestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("ARCHIVED_FILES"));
    ASSERT_EQ(sizeInBytes, rset.columnUint64("ARCHIVED_BYTES"));
    ASSERT_EQ(1u, rset.columnUint64("FAILED_TO_ARCHIVE_FILES"));
    ASSERT_EQ(sizeInBytes, rset.columnUint64("FAILED_TO_ARCHIVE_BYTES"));
  }
  {
    // The counts for each tape must agree with the total. The mount of the new copy wrote the
    // successful copy to its destination tape. The sweep counts that VID in
    // REPACK_REQUEST_DESTINATION_STATISTICS, as the success path does.
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      SELECT VID, ARCHIVED_FILES, ARCHIVED_BYTES
      FROM REPACK_REQUEST_DESTINATION_STATISTICS WHERE REPACK_REQUEST_ID = :REQID
    )SQL");
    stmt.bindUint64(":REQID", repackRequestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ("V-XFORM-ADDED-DST", rset.columnString("VID"));
    ASSERT_EQ(1u, rset.columnUint64("ARCHIVED_FILES"));
    ASSERT_EQ(sizeInBytes, rset.columnUint64("ARCHIVED_BYTES"));
    ASSERT_FALSE(rset.next());
  }
}

// ArchiveJobQueueRow::moveFailedRepackJobBatchToFailedQueueTable() takes a single-copy
// failure and the failures of a complete multi-copy group on two separate paths. See the
// comment in that function. A single-copy row moves as soon as it fails, with no join. For a
// multi-copy group, the statement reads every failed multi-copy row before it applies :LIMIT.
// One group therefore never depends on the batch window of another group. This test covers
// the three results in one call. A failed single-copy job moves at once. A failed multi-copy
// group whose sibling also failed is complete and moves as a pair. A failed multi-copy group
// whose sibling still transfers stays where it is, and the statement neither loses it nor
// moves it early.
TEST_P(RelationalDBTest, repackMoveFailedBatchHandlesSingleAndMultiCopyGroupsIndependently) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-MOVEFAILED";
  const std::string tapePool = "repackTapePoolMoveFailed";
  // The second copy of the incomplete group goes to a tape pool that this test never mounts.
  // That row therefore stays in the pending queue. The test does not depend on the
  // PRIORITY and ARCHIVE_FILE_ID order of moveJobsToDbActiveQueue() to leave the correct row
  // in one shared pool.
  const std::string heldTapePool = "repackTapePoolMoveFailedHeld";
  auto mountPolicy = makeMountPolicy(1000);
  cta::SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                           "/repack/buffer",
                                                           cta::common::dataStructures::RepackInfo::Type::MoveOnly,
                                                           mountPolicy,
                                                           false,
                                                           10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  const uint64_t repackRequestId = getRepackRequestId(db.getRelationalDB(), vid);

  constexpr uint64_t singleCopyFileId = 995001;
  constexpr uint64_t completeGroupFileId = 995002;
  constexpr uint64_t incompleteGroupFileId = 995003;
  {
    auto conn = db.getRelationalDB().getConn();
    // Single-copy failure: REQUEST_JOB_COUNT = 1, no sibling at all.
    insertRepackArchivePendingJob(conn, repackRequestId, singleCopyFileId, tapePool, 1000, 0, 1, 0, 5, 1, 1);
    // A complete multi-copy group. The test dispatches both copies below, and fails them.
    insertRepackArchivePendingJob(conn, repackRequestId, completeGroupFileId, tapePool, 1000, 0, 1, 0, 5, 1, 2);
    insertRepackArchivePendingJob(conn, repackRequestId, completeGroupFileId, tapePool, 1000, 0, 1, 0, 5, 2, 2);
    // An incomplete multi-copy group. The test dispatches copy 1 and fails it. Copy 2 goes to
    // the tape pool that no mount reads.
    insertRepackArchivePendingJob(conn, repackRequestId, incompleteGroupFileId, tapePool, 1000, 0, 1, 0, 5, 1, 2);
    insertRepackArchivePendingJob(conn, repackRequestId, incompleteGroupFileId, heldTapePool, 1000, 0, 1, 0, 5, 2, 2);
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-MOVEFAILED-DST");

  // Dispatch everything queued to this mount's own tape pool: 4 of the 5 pending rows.
  auto jobs = mount->getNextJobBatch(4, 1'000'000, lc);
  ASSERT_EQ(4u, jobs.size());

  {
    // The row of that pool stays in REPACK_ARCHIVE_PENDING_QUEUE, with no change.
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT COUNT(*) AS CNT FROM REPACK_ARCHIVE_PENDING_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("CNT"));
  }

  // Fail every dispatched job: one at a time, mirroring MigrationReportPacker's own
  // accumulate-then-flush pattern.
  for (auto& job : jobs) {
    job->prepareFailTransfer("simulated terminal transfer failure for moveFailedRepackJobBatchToFailedQueueTable "
                             "independence test");
    std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch {job.get()};
    mount->failTransferBatch(failBatch, lc);
  }

  db.getNextFailedArchiveRepackReportBatch(lc);

  auto conn = db.getRelationalDB().getConn();
  {
    // Single-copy job and the complete group's two copies all moved: 3 rows total.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(3u, rset.columnUint64("C"));
  }
  {
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE WHERE ARCHIVE_FILE_ID IN (:A, :B)");
    stmt.bindUint64(":A", singleCopyFileId);
    stmt.bindUint64(":B", completeGroupFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(3u, rset.columnUint64("C"));
  }
  {
    // The incomplete group's failed copy is left behind, still failed, still visible, not lost
    // and not swept early.
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                "WHERE ARCHIVE_FILE_ID = :A AND STATUS = 'AJS_ToReportToRepackForFailure'");
    stmt.bindUint64(":A", incompleteGroupFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("C"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE WHERE ARCHIVE_FILE_ID = :A");
    stmt.bindUint64(":A", incompleteGroupFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("C"));
  }
}

// ArchiveJobQueueRow::updateRepackJobSuccess() must never move a row from ReadyForDeletion
// back to AJS_ToReportToRepackForSuccess. A caller can repeat the same success. The report
// recovery does that: the repack branch of failReportBatch() always calls this function, and
// the first write sometimes reached the database. Without the guard on the status, the second
// call finds its own row by JOB_ID, with no test on the status. It then reads its group as
// incomplete, because the sibling is also at ReadyForDeletion and not at
// AJS_ToReportToRepackForSuccess. It moves its own row back, the sibling stays at
// ReadyForDeletion, and the group stops there.
TEST_P(RelationalDBTest, repackUpdateSuccessReplayDoesNotDemoteAlreadyReadyForDeletionSibling) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPLAY";
  const std::string tapePool = "repackTapePoolReplay";
  auto mountPolicy = makeMountPolicy(1000);
  cta::SchedulerDatabase::QueueRepackRequest repackRequest(vid,
                                                           "/repack/buffer",
                                                           cta::common::dataStructures::RepackInfo::Type::MoveOnly,
                                                           mountPolicy,
                                                           false,
                                                           10);
  repackRequest.m_creationLog = {"user", "host", 1000};
  db.queueRepack(repackRequest, lc);
  const uint64_t repackRequestId = getRepackRequestId(db.getRelationalDB(), vid);

  constexpr uint64_t archiveFileId = 995004;
  {
    auto conn = db.getRelationalDB().getConn();
    insertRepackArchivePendingJob(conn, repackRequestId, archiveFileId, tapePool, 1000, 0, 5, 0, 5, 1, 2);
    insertRepackArchivePendingJob(conn, repackRequestId, archiveFileId, tapePool, 1000, 0, 5, 0, 5, 2, 2);
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-REPLAY-DST");
  auto jobs = mount->getNextJobBatch(2, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // The bookkeeping write of copy A fails. The repack branch of failReportBatch() recovers it,
  // and always calls updateRepackJobSuccess(). See the comment in that function. The sibling
  // did not settle, so A parks.
  jobs.front()->prepareFailReport("simulated bookkeeping write recovery for copy A");
  std::vector<cta::SchedulerDatabase::ArchiveJob*> batchA {jobs.front().get()};
  mount->failReportBatch(batchA, lc);

  // Copy B settles the same way: the group is now complete, so this call promotes both A and B
  // to ReadyForDeletion together.
  jobs.back()->prepareFailReport("simulated bookkeeping write recovery for copy B");
  std::vector<cta::SchedulerDatabase::ArchiveJob*> batchB {jobs.back().get()};
  mount->failReportBatch(batchB, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                "WHERE ARCHIVE_FILE_ID = :A AND STATUS = 'ReadyForDeletion'");
    stmt.bindUint64(":A", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("C"));
  }

  // The recovery call for copy A runs a second time. jobs.front() is a live job object,
  // because failReportBatch() does not return it to the pool, unlike setJobBatchTransferred()
  // and setRepackJobBatchTransferred(). This is a mount session that repeats a write after it
  // sees no result.
  mount->failReportBatch(batchA, lc);

  // Both rows must still be exactly where the first settlement left them.
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                "WHERE ARCHIVE_FILE_ID = :A AND STATUS = 'ReadyForDeletion'");
    stmt.bindUint64(":A", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("C"));
  }
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                "WHERE ARCHIVE_FILE_ID = :A AND STATUS = 'AJS_ToReportToRepackForSuccess'");
    stmt.bindUint64(":A", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("C"));
  }
}

// A repack transfer fails and still has retries, so it returns to the queue and sends no
// report. This test also covers a repack catalogue-update failure. MigrationReportPacker.cpp
// sends that failure through failTransfer() as well. Only FailedReportMoveToQueue reaches
// failReport(), as the recovery test below shows.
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
    // The job is one retry below its limit, so this failure returns it to the queue.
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

  // Simulate the physical transfer failing exactly as MigrationReportPacker does: accumulate via
  // prepareFailTransfer() (in-memory only), then flush through ArchiveMount::failTransferBatch().
  jobs.front()->prepareFailTransfer("simulated transfer failure");
  {
    std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch {jobs.front().get()};
    mount->failTransferBatch(failBatch, lc);
  }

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

// A repack transfer fails on its last retry. The job becomes a failure, moves to
// REPACK_ARCHIVE_FAILED_QUEUE, and the counters of the repack request record it.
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
    // The job is on its last retry, so this failure is terminal.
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

  // Simulate the physical transfer failing exactly as MigrationReportPacker does: accumulate via
  // prepareFailTransfer() (in-memory only), then flush through ArchiveMount::failTransferBatch().
  jobs.front()->prepareFailTransfer("simulated terminal transfer failure");
  {
    std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch {jobs.front().get()};
    mount->failTransferBatch(failBatch, lc);
  }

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

// The UPDATE for a terminal repack failure must lock its rows in the canonical
// (REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID) order. Every other locker of this table uses
// that order: the group locks of the settlement, and the lock of a cancellation. A batch that
// locks in VALUES order can hold a later row and wait for an earlier row that another locker
// holds (40P01). Connection 1 holds the first row in canonical order, and the test gives the
// batch the last row first. The failure batch must therefore wait for the first row and hold
// nothing, so a NOWAIT probe of the later row passes. With a lock in VALUES order, the batch
// holds that row already.
TEST_P(RelationalDBTest, repackTerminalFailureBatchLocksRowsInCanonicalOrder) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-FAILORD";
  const std::string tapePool = "repackTapePoolFailOrd";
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

  constexpr uint64_t firstFileId = 990401;   // canonical-first (lower ARCHIVE_FILE_ID)
  constexpr uint64_t secondFileId = 990402;  // canonical-second
  {
    auto conn = db.getRelationalDB().getConn();
    for (uint64_t afid : {firstFileId, secondFileId}) {
      insertRepackArchivePendingJob(conn,
                                    repackRequestId,
                                    afid,
                                    tapePool,
                                    5000,
                                    /*totalRetries=*/1,
                                    /*maxTotalRetries=*/2,
                                    /*totalReportRetries=*/0,
                                    /*maxReportRetries=*/2);
    }
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-REPACK-FAILORD-DST");
  auto jobs = mount->getNextJobBatch(2, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());
  for (auto& job : jobs) {
    job->prepareFailTransfer("terminal transfer failure, lock-order test");
  }
  // The batch starts with the second row in canonical order. A lock in VALUES order takes that
  // row before it waits.
  std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch;
  for (auto& job : jobs) {
    if (job->archiveFile.archiveFileID == secondFileId) {
      failBatch.push_back(job.get());
    }
  }
  for (auto& job : jobs) {
    if (job->archiveFile.archiveFileID == firstFileId) {
      failBatch.push_back(job.get());
    }
  }
  ASSERT_EQ(2u, failBatch.size());

  // Connection 1 holds the canonical-first row, exactly where an ordered competitor holds it.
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
    auto stmt = conn1.createStmt("SELECT JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                 "WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID FOR UPDATE");
    stmt.bindUint64(":ARCHIVE_FILE_ID", firstFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
  }

  std::thread failer([&mount, &failBatch] {
    try {
      auto failLogger = makeLogger();
      cta::log::LogContext failLc(*failLogger);
      mount->failTransferBatch(failBatch, failLc);
    } catch (...) {}
  });

  // Wait until the failure batch is blocked by conn1 (see the lock-order tests in
  // RelationalDBRepackLockOrderTest.cpp for the polling rationale).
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

  // While the batch waits for the first row in canonical order, it must hold nothing. The
  // second row is free. With a lock in VALUES order, the batch holds it and this probe throws.
  bool secondRowStillFree = false;
  if (sawLockWait) {
    try {
      auto stmt = conn1.createStmt("SELECT JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                   "WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID FOR UPDATE NOWAIT");
      stmt.bindUint64(":ARCHIVE_FILE_ID", secondFileId);
      auto rset = stmt.executeQuery();
      secondRowStillFree = rset.next();
    } catch (...) {
      secondRowStillFree = false;  // lock_not_available: the batch locked in VALUES order
    }
  }

  conn1.rollback();
  failer.join();

  ASSERT_TRUE(sawLockWait);
  EXPECT_TRUE(secondRowStillFree) << "the terminal failure batch held a later-sorting row while waiting for an "
                                     "earlier one - VALUES-order locking, the AB-BA half against ordered lockers";

  // With the lock released the batch completed: both rows reached the terminal failure status.
  auto conn = db.getRelationalDB().getConn();
  for (uint64_t afid : {firstFileId, secondFileId}) {
    auto stmt = conn.createStmt("SELECT STATUS FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                                "WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", afid);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForFailure),
              rset.columnString("STATUS"));
  }
}

//------------------------------------------------------------------------------
// The failure paths of a repack archive batch: the isRepack branches of
// failTransferBatchExceedRetries() and failTransferBatchRequeue(). These tests also cover the
// REQUEST_JOB_COUNT that the transformation writes, which both paths use.
//------------------------------------------------------------------------------

// Counts rows of one file in REPACK_ARCHIVE_ACTIVE_QUEUE that are in the given status.
uint64_t
countRepackArchiveActive(cta::rdbms::Conn& conn, uint64_t archiveFileId, cta::schedulerdb::ArchiveJobStatus status) {
  auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_ACTIVE_QUEUE"
                              " WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID AND STATUS = :STATUS");
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  stmt.bindString(":STATUS", cta::to_string(status));
  auto rset = stmt.executeQuery();
  if (!rset.next()) {
    throw cta::exception::Exception("In countRepackArchiveActive(): no row returned.");
  }
  return rset.columnUint64("C");
}

uint64_t countRowsForFile(cta::rdbms::Conn& conn, const std::string& table, uint64_t archiveFileId) {
  auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM " + table + " WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  auto rset = stmt.executeQuery();
  if (!rset.next()) {
    throw cta::exception::Exception("In countRowsForFile(): no row returned.");
  }
  return rset.columnUint64("C");
}

// Inserts a finished repack retrieve job into REPACK_RETRIEVE_ACTIVE_QUEUE. A job that
// reaches that queue through the scheduler needs a complete tape session. retrievedCopyNb is
// the copy that the mount read from the repack tape.
// RepackRequest::addSubrequestsAndUpdateStats() always takes the active copy number from the
// copy on the repack VID, because bestVid is always repackInfo.vid. For a Move repack that is
// also the copy that moves. rearchiveCopyNbs and rearchiveTapePools are the comma-separated
// columns that Scheduler::expandRepackRequest() fills from copyNbsToRearchive.
void insertRepackRetrieveJobReadyForTransform(cta::rdbms::Conn& conn,
                                              uint64_t repackRequestId,
                                              uint64_t archiveFileId,
                                              const std::string& vid,
                                              const std::string& storageClass,
                                              uint16_t retrievedCopyNb,
                                              const std::string& rearchiveCopyNbs,
                                              const std::string& rearchiveTapePools) {
  auto stmt = conn.createStmt(R"SQL(
    INSERT INTO REPACK_RETRIEVE_ACTIVE_QUEUE (
      REPACK_REQUEST_ID, RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID,
      CREATION_TIME, START_TIME, STORAGE_CLASS, SIZE_IN_BYTES, VID, TAPE_POOL, MOUNT_POLICY,
      PRIORITY, MIN_RETRIEVE_REQUEST_AGE, COPY_NB, MOUNT_ID,
      REPACK_REARCHIVE_COPY_NBS, REPACK_REARCHIVE_TAPE_POOLS
    ) VALUES (
      :REPACK_REQUEST_ID, :RETRIEVE_REQUEST_ID, 1, :STATUS, :ARCHIVE_FILE_ID,
      500, :START_TIME, :STORAGE_CLASS, 1000, :VID, 'tapePoolA', 'mountPolicy',
      1, 3600, :COPY_NB, 42,
      :REARCHIVE_COPY_NBS, :REARCHIVE_TAPE_POOLS
    )
  )SQL");
  stmt.bindUint64(":REPACK_REQUEST_ID", repackRequestId);
  // No uniqueness constraint on RETRIEVE_REQUEST_ID here. Reusing archiveFileId keeps it simple and
  // mirrors what the transform copies into ARCHIVE_REQUEST_ID for every copy of the file.
  stmt.bindUint64(":RETRIEVE_REQUEST_ID", archiveFileId);
  stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToReportToRepackForSuccess));
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  stmt.bindUint64(":START_TIME", static_cast<uint64_t>(cta::utils::getCurrentEpochTime()));
  stmt.bindString(":STORAGE_CLASS", storageClass);
  stmt.bindString(":VID", vid);
  stmt.bindUint16(":COPY_NB", retrievedCopyNb);
  stmt.bindString(":REARCHIVE_COPY_NBS", rearchiveCopyNbs);
  stmt.bindString(":REARCHIVE_TAPE_POOLS", rearchiveTapePools);
  stmt.executeNonQuery();
}

// The transform's central contract: it inserts exactly one archive job per entry in
// REPACK_REARCHIVE_COPY_NBS, so rows inserted == CARDINALITY(REPACK_REARCHIVE_COPY_NBS) ==
// REQUEST_JOB_COUNT. MoveOnly lists only the moved copy, which IS the retrieved copy, so
// BASE_INSERT fires once and ALTERNATE_INSERT not at all.
TEST_P(RelationalDBTest, repackTransformMoveOnlyQueuesExactlyTheMovedCopy) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-XFORM-MOVEONLY";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t archiveFileId = 991001;
  {
    auto conn = db.getRelationalDB().getConn();
    insertRepackRetrieveJobReadyForTransform(conn,
                                             repackRequestId,
                                             archiveFileId,
                                             vid,
                                             s_storageClassName,
                                             /*retrievedCopyNb=*/1,
                                             /*rearchiveCopyNbs=*/"1",
                                             /*rearchiveTapePools=*/"tapePoolA");
  }

  db.getNextSuccessfulRetrieveRepackReportBatch(lc);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT COPY_NB, REQUEST_JOB_COUNT FROM REPACK_ARCHIVE_PENDING_QUEUE"
                              " WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID ORDER BY COPY_NB");
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(1u, rset.columnUint64("COPY_NB"));
  ASSERT_EQ(1u, rset.columnUint64("REQUEST_JOB_COUNT"));
  // Exactly one row: REQUEST_JOB_COUNT must equal the number of archive jobs actually queued.
  ASSERT_FALSE(rset.next());
}

// AddCopiesOnly. The moved-copy block of Scheduler::expandRepackRequest() runs only for
// MoveAndAddCopies and MoveOnly, so copyNbsToRearchive holds the copies that the file does
// not have. The recalled copy must not go to tape again. It is already there, and
// totalFilesToArchive does not count it. A BASE_INSERT without a condition would queue a
// second archive job for that copy. REQUEST_JOB_COUNT would then be 1, one less than the two
// rows of the insert. A REQUEST_JOB_COUNT below the size of the group makes every test on a
// multi-copy group pass on the first copy that settles. updateRepackJobSuccess() and
// moveFailedRepackJobBatchToFailedQueueTable() would then release the repack buffer file
// while a drive still writes the other copy.
TEST_P(RelationalDBTest, repackTransformAddCopiesOnlyQueuesOnlyTheMissingCopy) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-XFORM-ADDONLY";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::AddCopiesOnly, mountPolicy);

  constexpr uint64_t archiveFileId = 991002;
  {
    auto conn = db.getRelationalDB().getConn();
    // Copy 1 is on tape already. The file needs copy 2 only, so the repack archives that one.
    insertRepackRetrieveJobReadyForTransform(conn,
                                             repackRequestId,
                                             archiveFileId,
                                             vid,
                                             s_storageClassName,
                                             /*retrievedCopyNb=*/1,
                                             /*rearchiveCopyNbs=*/"2",
                                             /*rearchiveTapePools=*/"tapePoolB");
  }

  db.getNextSuccessfulRetrieveRepackReportBatch(lc);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT COPY_NB, REQUEST_JOB_COUNT, TAPE_POOL FROM REPACK_ARCHIVE_PENDING_QUEUE"
                              " WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID ORDER BY COPY_NB");
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  // Only the added copy, on its own archive route: never the retrieved copy 1.
  ASSERT_EQ(2u, rset.columnUint64("COPY_NB"));
  ASSERT_EQ("tapePoolB", rset.columnString("TAPE_POOL"));
  ASSERT_EQ(1u, rset.columnUint64("REQUEST_JOB_COUNT"));
  ASSERT_FALSE(rset.next());
}

// A repack copy with no more retries must settle alone. Another drive still writes its
// sibling. For repack, unlike the user workflow, the release of the repack buffer file waits
// for every copy of the group. An early settlement of the sibling therefore deletes the
// source file while a drive reads it.
TEST_P(RelationalDBTest, repackArchiveFailTransferBatchExceedRetriesLeavesMidTransferSiblingAlone) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-BATCH-SIB";
  const std::string tapePool = "repackTapePoolBatchSib";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveAndAddCopies, mountPolicy);

  constexpr uint64_t archiveFileId = 992001;
  constexpr uint64_t sizeInBytes = 7000;
  {
    auto conn = db.getRelationalDB().getConn();
    // Two copies of one file in one repack request: same ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT = 2.
    for (uint16_t copyNb : {uint16_t(1), uint16_t(2)}) {
      insertRepackArchivePendingJob(conn,
                                    repackRequestId,
                                    archiveFileId,
                                    tapePool,
                                    sizeInBytes,
                                    /*totalRetries=*/0,
                                    /*maxTotalRetries=*/1,
                                    /*totalReportRetries=*/0,
                                    /*maxReportRetries=*/2,
                                    copyNb,
                                    /*requestJobCount=*/2);
    }
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-RPK-BATCH-SIB-DST");
  auto jobs = mount->getNextJobBatch(2, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // Fail exactly one copy. The other stays mid-transfer on this mount.
  jobs.front()->prepareFailTransfer("simulated terminal transfer failure for one copy");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  {
    auto conn = db.getRelationalDB().getConn();
    ASSERT_EQ(1u,
              countRepackArchiveActive(conn,
                                       archiveFileId,
                                       cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForFailure));
    // The other sibling keeps its transfer status. An UPDATE on ARCHIVE_REQUEST_ID, which is
    // correct for a user multi-copy request, settles it as well.
    ASSERT_EQ(
      1u,
      countRepackArchiveActive(conn, archiveFileId, cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
  }

  // The group is not complete, so the report routine moves no row and counts no failure. A
  // move starts deleteDiskFiles() on the buffer file that the other copy reads.
  db.getNextFailedArchiveRepackReportBatch(lc);
  {
    auto conn = db.getRelationalDB().getConn();
    ASSERT_EQ(0u, countRowsForFile(conn, "REPACK_ARCHIVE_FAILED_QUEUE", archiveFileId));
    ASSERT_EQ(2u, countRowsForFile(conn, "REPACK_ARCHIVE_ACTIVE_QUEUE", archiveFileId));
  }
  const auto repackInfo = db.getRepackInfo(vid);
  ASSERT_EQ(0u, repackInfo.failedFilesToArchive);
}

// After every copy of the group settles, the whole group moves together, with the
// successes. The request counts one failure for each copy. The unit of the counters is the
// archive job, and totalFilesToArchive also counts one for each copy.
TEST_P(RelationalDBTest, repackArchiveFailTransferBatchExceedRetriesMovesGroupOnceEveryCopySettles) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-BATCH-GRP";
  const std::string tapePool = "repackTapePoolBatchGrp";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveAndAddCopies, mountPolicy);

  constexpr uint64_t archiveFileId = 992002;
  constexpr uint64_t sizeInBytes = 7000;
  {
    auto conn = db.getRelationalDB().getConn();
    for (uint16_t copyNb : {uint16_t(1), uint16_t(2)}) {
      insertRepackArchivePendingJob(conn,
                                    repackRequestId,
                                    archiveFileId,
                                    tapePool,
                                    sizeInBytes,
                                    0,
                                    1,
                                    0,
                                    2,
                                    copyNb,
                                    /*requestJobCount=*/2);
    }
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-RPK-BATCH-GRP-DST");
  auto jobs = mount->getNextJobBatch(2, 1'000'000, lc);
  ASSERT_EQ(2u, jobs.size());

  // Both copies fail in one batch, as they would if the whole mount's task queue failed.
  std::vector<SchedulerDatabase::ArchiveJob*> batch;
  for (auto& job : jobs) {
    job->prepareFailTransfer("simulated terminal transfer failure");
    batch.push_back(job.get());
  }
  mount->failTransferBatch(batch, lc);

  {
    auto conn = db.getRelationalDB().getConn();
    ASSERT_EQ(2u,
              countRepackArchiveActive(conn,
                                       archiveFileId,
                                       cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForFailure));
  }

  db.getNextFailedArchiveRepackReportBatch(lc);
  {
    auto conn = db.getRelationalDB().getConn();
    ASSERT_EQ(0u, countRowsForFile(conn, "REPACK_ARCHIVE_ACTIVE_QUEUE", archiveFileId));
    ASSERT_EQ(2u, countRowsForFile(conn, "REPACK_ARCHIVE_FAILED_QUEUE", archiveFileId));
  }
  const auto repackInfo = db.getRepackInfo(vid);
  ASSERT_EQ(2u, repackInfo.failedFilesToArchive);
  ASSERT_EQ(2 * sizeInBytes, repackInfo.failedBytesToArchive);
}

// Single-copy repack through the batch path: no siblings to wait for, so the row settles and is
// swept on the very next reporting pass.
TEST_P(RelationalDBTest, repackArchiveFailTransferBatchExceedRetriesSingleCopy) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-BATCH-ONE";
  const std::string tapePool = "repackTapePoolBatchOne";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t archiveFileId = 992003;
  constexpr uint64_t sizeInBytes = 5000;
  {
    auto conn = db.getRelationalDB().getConn();
    insertRepackArchivePendingJob(conn, repackRequestId, archiveFileId, tapePool, sizeInBytes, 0, 1, 0, 2);
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-RPK-BATCH-ONE-DST");
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("simulated terminal transfer failure");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  db.getNextFailedArchiveRepackReportBatch(lc);
  {
    auto conn = db.getRelationalDB().getConn();
    ASSERT_EQ(0u, countRowsForFile(conn, "REPACK_ARCHIVE_ACTIVE_QUEUE", archiveFileId));
    ASSERT_EQ(1u, countRowsForFile(conn, "REPACK_ARCHIVE_FAILED_QUEUE", archiveFileId));
  }
  const auto repackInfo = db.getRepackInfo(vid);
  ASSERT_EQ(1u, repackInfo.failedFilesToArchive);
  ASSERT_EQ(sizeInBytes, repackInfo.failedBytesToArchive);
}

// The repack requeue branch (failTransferBatchRequeue with isRepack = true): with retries left the
// row goes back to REPACK_ARCHIVE_PENDING_QUEUE, not to the user tables.
TEST_P(RelationalDBTest, repackArchiveFailTransferBatchRequeuesBeforeExceedingRetries) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-BATCH-RQ";
  const std::string tapePool = "repackTapePoolBatchRq";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t archiveFileId = 992004;
  {
    auto conn = db.getRelationalDB().getConn();
    // Plenty of retries left, both total and within-mount: this failure must requeue.
    insertRepackArchivePendingJob(conn, repackRequestId, archiveFileId, tapePool, 4000, 0, 3, 0, 2);
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-RPK-BATCH-RQ-DST");
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("simulated transient transfer failure");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  ASSERT_EQ(0u, countRowsForFile(conn, "REPACK_ARCHIVE_ACTIVE_QUEUE", archiveFileId));
  auto stmt = conn.createStmt("SELECT STATUS, TOTAL_RETRIES, RETRIES_WITHIN_MOUNT, MOUNT_ID"
                              " FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack), rset.columnString("STATUS"));
  ASSERT_EQ(1u, rset.columnUint64("TOTAL_RETRIES"));
  // Within-mount budget not exhausted, so the job keeps its mount for another attempt.
  ASSERT_EQ(1u, rset.columnUint64("RETRIES_WITHIN_MOUNT"));
  ASSERT_TRUE(rset.columnOptionalUint64("MOUNT_ID").has_value());
  ASSERT_FALSE(rset.next());
}

// The same ARCHIVE_FILE_ID can belong to two repack requests at the same time, one for each
// tape with a copy. Those rows are not siblings. Each request has its own buffer file, its
// own group and its own statistics. A group on ARCHIVE_FILE_ID alone counts the failed copy
// of request B in the group of request A. Request A then looks complete, and the sweep moves
// the rows of request B and deletes its buffer file.
TEST_P(RelationalDBTest, repackArchiveFailedGroupIsScopedToItsOwnRepackRequest) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  auto mountPolicy = makeMountPolicy(1000);
  const std::string vidA = "V-SCOPE-A";
  const std::string vidB = "V-SCOPE-B";
  const std::string tapePoolA = "repackScopePoolA";
  const std::string tapePoolB = "repackScopePoolB";
  const std::string tapePoolC = "repackScopePoolC";
  const uint64_t repackRequestIdA =
    queueRepackAndGetId(db, lc, vidA, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);
  const uint64_t repackRequestIdB =
    queueRepackAndGetId(db, lc, vidB, common::dataStructures::RepackInfo::Type::MoveAndAddCopies, mountPolicy);

  constexpr uint64_t archiveFileId = 993001;
  constexpr uint64_t sizeInBytes = 6000;
  {
    auto conn = db.getRelationalDB().getConn();
    // Request A: single copy of the file, complete on its own once it fails.
    insertRepackArchivePendingJob(conn, repackRequestIdA, archiveFileId, tapePoolA, sizeInBytes, 0, 1, 0, 2, 1, 1);
    // Request B: two copies of the SAME file. One will fail. The other is never dispatched, so B's
    // group stays incomplete and must not move.
    insertRepackArchivePendingJob(conn, repackRequestIdB, archiveFileId, tapePoolB, sizeInBytes, 0, 1, 0, 2, 1, 2);
    insertRepackArchivePendingJob(conn, repackRequestIdB, archiveFileId, tapePoolC, sizeInBytes, 0, 1, 0, 2, 2, 2);
  }

  for (const auto& [pool, dest] : std::vector<std::pair<std::string, std::string>> {
         {tapePoolA, "V-SCOPE-A-DEST"},
         {tapePoolB, "V-SCOPE-B-DEST"}
  }) {
    auto mount = createRepackArchiveMount(db, lc, pool, dest);
    auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
    ASSERT_EQ(1u, jobs.size());
    jobs.front()->prepareFailTransfer("simulated terminal transfer failure");
    std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
    mount->failTransferBatch(batch, lc);
  }

  db.getNextFailedArchiveRepackReportBatch(lc);

  {
    auto conn = db.getRelationalDB().getConn();
    // Only request A's copy moved.
    auto stmt = conn.createStmt("SELECT REPACK_REQUEST_ID FROM REPACK_ARCHIVE_FAILED_QUEUE"
                                " WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(repackRequestIdA, rset.columnUint64("REPACK_REQUEST_ID"));
    ASSERT_FALSE(rset.next());
    // The failed copy of B waits for its sibling.
    ASSERT_EQ(1u,
              countRepackArchiveActive(conn,
                                       archiveFileId,
                                       cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForFailure));
  }

  ASSERT_EQ(1u, db.getRepackInfo(vidA).failedFilesToArchive);
  ASSERT_EQ(0u, db.getRepackInfo(vidB).failedFilesToArchive);
}

// A group that the sweep moves is not always a failure in full. One copy of a multi-copy
// file can fail for ever while its sibling reaches tape and the catalogue. The sweep takes
// both rows, and each row goes to the counter of its own result. A count of the surviving
// copy as a failure keeps the totals correct, and the request still ends at RRS_Failed. It
// reports a copy on tape as lost, and `cta-admin repack ls` then shows too few archived
// files.
TEST_P(RelationalDBTest, repackArchiveFailedGroupCreditsEachCopyByItsOwnOutcome) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-MIXED";
  const std::string tapePoolFailed = "repackMixedPoolFailed";
  const std::string tapePoolOk = "repackMixedPoolOk";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveAndAddCopies, mountPolicy);

  constexpr uint64_t archiveFileId = 996001;
  constexpr uint64_t sizeInBytes = 8000;
  {
    auto conn = db.getRelationalDB().getConn();
    // The expansion records two archive copies for this file. The last assertion compares the
    // counters of each copy with this total.
    auto stmt = conn.createStmt(R"SQL(
      UPDATE REPACK_REQUEST_TRACKING
      SET TOTAL_FILES_TO_ARCHIVE = 2, TOTAL_FILES_TO_RETRIEVE = 0, IS_EXPAND_FINISHED = TRUE
      WHERE REPACK_REQUEST_ID = :REQID
    )SQL");
    stmt.bindUint64(":REQID", repackRequestId);
    stmt.executeNonQuery();
    // Two copies of one file, one for each destination pool, so that the test drives them
    // separately.
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePoolFailed,
                                  sizeInBytes,
                                  /*totalRetries=*/0,
                                  /*maxTotalRetries=*/1,
                                  /*totalReportRetries=*/0,
                                  /*maxReportRetries=*/1,
                                  /*copyNb=*/1,
                                  /*requestJobCount=*/2);
    insertRepackArchivePendingJob(conn,
                                  repackRequestId,
                                  archiveFileId,
                                  tapePoolOk,
                                  sizeInBytes,
                                  0,
                                  1,
                                  0,
                                  1,
                                  /*copyNb=*/2,
                                  /*requestJobCount=*/2);
  }

  // Copy 1: transfer fails terminally.
  {
    auto mount = createRepackArchiveMount(db, lc, tapePoolFailed, "V-REPACK-MIXED-DEST1");
    auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
    ASSERT_EQ(1u, jobs.size());
    jobs.front()->prepareFailTransfer("simulated terminal transfer failure for copy 1");
    std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
    mount->failTransferBatch(batch, lc);
  }

  // Copy 2 reaches tape. A real repack success through reportJobsBatchTransferred() needs a
  // complete tape session, so the test uses the repack branch of failReportBatch(). For repack
  // that branch is updateRepackJobSuccess(), which recovers the lost bookkeeping write and is
  // the success transition. See ArchiveMount::failReportBatch(). The group has a failure, so
  // this copy stays at AJS_ToReportToRepackForSuccess and does not move to ReadyForDeletion.
  {
    auto mount = createRepackArchiveMount(db, lc, tapePoolOk, "V-REPACK-MIXED-DEST2");
    auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
    ASSERT_EQ(1u, jobs.size());
    jobs.front()->prepareFailReport("simulated scheduler bookkeeping write failure for copy 2");
    std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
    mount->failReportBatch(batch, lc);
  }

  {
    auto conn = db.getRelationalDB().getConn();
    ASSERT_EQ(1u,
              countRepackArchiveActive(conn,
                                       archiveFileId,
                                       cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForFailure));
    ASSERT_EQ(1u,
              countRepackArchiveActive(conn,
                                       archiveFileId,
                                       cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForSuccess));
  }

  db.getNextFailedArchiveRepackReportBatch(lc);

  {
    auto conn = db.getRelationalDB().getConn();
    // Every copy has settled, so the whole group moves: the surviving copy's row included, which is
    // what makes the partial outcome inspectable.
    ASSERT_EQ(0u, countRowsForFile(conn, "REPACK_ARCHIVE_ACTIVE_QUEUE", archiveFileId));
    ASSERT_EQ(2u, countRowsForFile(conn, "REPACK_ARCHIVE_FAILED_QUEUE", archiveFileId));
  }

  const auto repackInfo = db.getRepackInfo(vid);
  // One copy lost, one copy on tape, and the counters say so.
  ASSERT_EQ(1u, repackInfo.failedFilesToArchive);
  ASSERT_EQ(sizeInBytes, repackInfo.failedBytesToArchive);
  ASSERT_EQ(1u, repackInfo.archivedFiles);
  ASSERT_EQ(sizeInBytes, repackInfo.archivedBytes);
  // The totals still agree with totalFilesToArchive, so the request can complete. It ends at
  // RRS_Failed, because the counters hold a failure. The presence of a failure, and not its
  // count, keeps the source tape in use.
  ASSERT_EQ(repackInfo.failedFilesToArchive + repackInfo.archivedFiles, repackInfo.totalFilesToArchive);
}

// The failure sweep credits each destination tape of the copies that reached tape. A copy that
// failed credits no tape. The counts of the tapes and the total of the request come from one
// statement. The sum of the tapes is therefore the total of the request.
TEST_P(RelationalDBTest, repackFailureSweepCreditsEveryDestinationTapeOfTheSweptGroup) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-DESTCREDIT-SRC";
  const std::string destVidOne = "V-DESTCREDIT-1";
  const std::string destVidTwo = "V-DESTCREDIT-2";
  const std::string failedVid = "V-DESTCREDIT-FAIL";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t reqId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveAndAddCopies, mountPolicy);

  constexpr uint64_t archiveFileId = 997201;
  constexpr uint64_t sizeInBytes = 1000;
  {
    auto conn = db.getRelationalDB().getConn();
    {
      auto stmt = conn.createStmt(R"SQL(
        UPDATE REPACK_REQUEST_TRACKING
        SET TOTAL_FILES_TO_ARCHIVE = 3, TOTAL_FILES_TO_RETRIEVE = 0, IS_EXPAND_FINISHED = TRUE
        WHERE REPACK_REQUEST_ID = :REQID
      )SQL");
      stmt.bindUint64(":REQID", reqId);
      stmt.executeNonQuery();
    }
    // One settled group of three copies. Copy 1 failed on the tape it never reached. Copy 2 and
    // copy 3 are on two different destination tapes.
    // One parameter name per row: the statement parser rejects a name that repeats.
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_ACTIVE_QUEUE (
        REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY,
        PRIORITY, MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
        CREATION_TIME, SRC_URL, STORAGE_CLASS, VID
      ) VALUES
      (:REQID1, :AREQID1, 3, :STATUS_FAILED, 'destCreditPool', 'mountPolicy', 1, 0, :AFID1, :SIZE1, 1,
       500, 500, :SRC_URL1, 'storageClass', :VID_FAILED),
      (:REQID2, :AREQID2, 3, :STATUS_OK2, 'destCreditPool', 'mountPolicy', 1, 0, :AFID2, :SIZE2, 2,
       500, 500, :SRC_URL2, 'storageClass', :VID_ONE),
      (:REQID3, :AREQID3, 3, :STATUS_OK3, 'destCreditPool', 'mountPolicy', 1, 0, :AFID3, :SIZE3, 3,
       500, 500, :SRC_URL3, 'storageClass', :VID_TWO)
    )SQL");
    const std::string statusFailed = cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForFailure);
    const std::string statusOk = cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForSuccess);
    stmt.bindString(":STATUS_FAILED", statusFailed);
    stmt.bindString(":STATUS_OK2", statusOk);
    stmt.bindString(":STATUS_OK3", statusOk);
    stmt.bindString(":VID_FAILED", failedVid);
    stmt.bindString(":VID_ONE", destVidOne);
    stmt.bindString(":VID_TWO", destVidTwo);
    for (const std::string& row : {std::string("1"), std::string("2"), std::string("3")}) {
      stmt.bindUint64(":REQID" + row, reqId);
      stmt.bindUint64(":AREQID" + row, archiveFileId);
      stmt.bindUint64(":AFID" + row, archiveFileId);
      stmt.bindUint64(":SIZE" + row, sizeInBytes);
      stmt.bindString(":SRC_URL" + row, "root://disk/destcredit");
    }
    stmt.executeNonQuery();
  }

  db.getNextFailedArchiveRepackReportBatch(lc);

  {
    auto conn = db.getRelationalDB().getConn();
    // The whole group moved, successes included.
    ASSERT_EQ(0u, countRowsForFile(conn, "REPACK_ARCHIVE_ACTIVE_QUEUE", archiveFileId));
    ASSERT_EQ(3u, countRowsForFile(conn, "REPACK_ARCHIVE_FAILED_QUEUE", archiveFileId));
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      SELECT VID, ARCHIVED_FILES, ARCHIVED_BYTES
      FROM REPACK_REQUEST_DESTINATION_STATISTICS
      WHERE REPACK_REQUEST_ID = :REQID
      ORDER BY VID
    )SQL");
    stmt.bindUint64(":REQID", reqId);
    auto rset = stmt.executeQuery();
    // One row for each tape that received a copy, and none for the tape of the failed copy.
    ASSERT_TRUE(rset.next());
    EXPECT_EQ(destVidOne, rset.columnString("VID"));
    EXPECT_EQ(1u, rset.columnUint64("ARCHIVED_FILES"));
    EXPECT_EQ(sizeInBytes, rset.columnUint64("ARCHIVED_BYTES"));
    ASSERT_TRUE(rset.next());
    EXPECT_EQ(destVidTwo, rset.columnString("VID"));
    EXPECT_EQ(1u, rset.columnUint64("ARCHIVED_FILES"));
    EXPECT_EQ(sizeInBytes, rset.columnUint64("ARCHIVED_BYTES"));
    ASSERT_FALSE(rset.next());
  }
  {
    auto conn = db.getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      SELECT trk.ARCHIVED_FILES, trk.ARCHIVED_BYTES, trk.FAILED_TO_ARCHIVE_FILES, trk.FAILED_TO_ARCHIVE_BYTES,
             (SELECT COALESCE(SUM(dst.ARCHIVED_FILES), 0)
                FROM REPACK_REQUEST_DESTINATION_STATISTICS dst
               WHERE dst.REPACK_REQUEST_ID = trk.REPACK_REQUEST_ID) AS DEST_FILES
      FROM REPACK_REQUEST_TRACKING trk
      WHERE trk.REPACK_REQUEST_ID = :REQID
    )SQL");
    stmt.bindUint64(":REQID", reqId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    EXPECT_EQ(2u, rset.columnUint64("ARCHIVED_FILES"));
    EXPECT_EQ(2 * sizeInBytes, rset.columnUint64("ARCHIVED_BYTES"));
    EXPECT_EQ(1u, rset.columnUint64("FAILED_TO_ARCHIVE_FILES"));
    EXPECT_EQ(sizeInBytes, rset.columnUint64("FAILED_TO_ARCHIVE_BYTES"));
    // The credit of the request is the sum of the credits of its tapes.
    EXPECT_EQ(rset.columnUint64("ARCHIVED_FILES"), rset.columnUint64("DEST_FILES"));
  }
}

// A repack report failure on the batch path, for a single-copy request. For repack, the end
// of the report retries means that the bookkeeping write failed, and not the job.
// failReportBatchExceedRetries() therefore calls updateRepackJobSuccess(). The row moves to
// ReadyForDeletion as a recovered success, and never to the failed queue.
TEST_P(RelationalDBTest, repackArchiveFailReportBatchSingleCopyRecoversAsSuccess) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-BATCH-RPT";
  const std::string tapePool = "repackTapePoolBatchRpt";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t archiveFileId = 994001;
  {
    auto conn = db.getRelationalDB().getConn();
    insertRepackArchivePendingJob(conn, repackRequestId, archiveFileId, tapePool, 3000, 0, 2, 0, 1);
  }

  auto mount = createRepackArchiveMount(db, lc, tapePool, "V-RPK-BATCH-RPT-DST");
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailReport("simulated scheduler bookkeeping write failure");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobs.front().get()};
  mount->failReportBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  ASSERT_EQ(0u, countRowsForFile(conn, "REPACK_ARCHIVE_FAILED_QUEUE", archiveFileId));
  ASSERT_EQ(1u, countRepackArchiveActive(conn, archiveFileId, cta::schedulerdb::ArchiveJobStatus::ReadyForDeletion));
}

// The repack transfer and the catalogue update succeed, and the write of that result to the
// scheduler database fails. failReportBatch() runs only after the catalogue write commits,
// through the catalogue_updated test in ArchiveMount::reportJobsBatchTransferred(). For
// repack, failReportBatchExceedRetries() recovers the lost write with
// updateRepackJobSuccess(), and the row moves to ReadyForDeletion. It does not record a
// success as a failure.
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

  // Simulate the scheduler-DB bookkeeping write failing after a successful transfer exactly as
  // MigrationReportPacker's FailedReportMoveToQueue catch does: accumulate via prepareFailReport()
  // (in-memory only), then flush through ArchiveMount::failReportBatch().
  jobs.front()->prepareFailReport("simulated scheduler bookkeeping write failure");
  {
    std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch {jobs.front().get()};
    mount->failReportBatch(failBatch, lc);
  }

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

// The multi-copy case of the same problem. updateRepackJobSuccess() moves every copy of a
// request with REQUEST_JOB_COUNT > 1 to ReadyForDeletion only after all copies report a
// success. Before that it writes AJS_ToReportToRepackForSuccess on the copy that reports. The
// recovery of copy 1 must not move the row to ReadyForDeletion while copy 2 has no transfer
// yet. getNextSuccessfulArchiveRepackReportBatch() would then delete the source file too
// early.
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

  // Two copies of the same logical file (same ARCHIVE_FILE_ID), one per tape pool: the usual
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
  jobsA.front()->prepareFailReport("simulated scheduler bookkeeping write failure for copy 1");
  {
    std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch {jobsA.front().get()};
    mountA->failReportBatch(failBatch, lc);
  }

  {
    // Copy 1: recovered to the intermediate "waiting for siblings" status, NOT ReadyForDeletion,
    // and NOT deleted: the request is not complete yet.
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
    // The counters hold nothing, and no file is deleted. The request is not complete.
    const auto repackInfoMidway = db.getRepackInfo(vid);
    ASSERT_EQ(0u, repackInfoMidway.archivedFiles);
    ASSERT_EQ(0u, repackInfoMidway.archivedBytes);
  }

  // Copy 2 now transfers, its catalogue update succeeds, and its bookkeeping write in the
  // scheduler database also fails. This is the last copy, so the recovery completes the request.
  auto mountB = createRepackArchiveMount(db, lc, tapePoolB, "V-MULTICOPY-DESTB");
  auto jobsB = mountB->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());
  jobsB.front()->prepareFailReport("simulated scheduler bookkeeping write failure for copy 2");
  {
    std::vector<cta::SchedulerDatabase::ArchiveJob*> failBatch {jobsB.front().get()};
    mountB->failReportBatch(failBatch, lc);
  }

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

// This test covers the test on STATUS in updateRepackJobSuccess(). A match on ARCHIVE_FILE_ID
// alone is not enough. In the test above, copy 2 is in the pending table when copy 1 settles.
// Here the test dispatches both copies into REPACK_ARCHIVE_ACTIVE_QUEUE first. Without the
// test on STATUS, the settlement of copy 1 writes AJS_ToReportToRepackForSuccess on copy 2.
// Copy 2 still transfers, and the two rows only share an ARCHIVE_FILE_ID.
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

  // The test dispatches both copies into REPACK_ARCHIVE_ACTIVE_QUEUE before one of them
  // settles. Copy 2 therefore transfers, and does not wait in a queue, when the code below
  // handles the success of copy 1.
  auto mountA = createRepackArchiveMount(db, lc, tapePoolA, "V-INFLIGHT-DESTA");
  auto jobsA = mountA->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsA.size());
  auto mountB = createRepackArchiveMount(db, lc, tapePoolB, "V-INFLIGHT-DESTB");
  auto jobsB = mountB->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());

  // Copy 1 transfers and its catalogue update succeeds, but the scheduler-DB bookkeeping write
  // fails: recovered the same way as the test above.
  jobsA.front()->prepareFailReport("simulated scheduler bookkeeping write failure for copy 1");
  std::vector<SchedulerDatabase::ArchiveJob*> batchA {jobsA.front().get()};
  mountA->failReportBatch(batchA, lc);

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

    // Copy 2 keeps its status. It still transfers, and does not become a success because it
    // shares the ARCHIVE_FILE_ID of copy 1.
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(2u, rset.columnUint64("COPY_NB"));
    ASSERT_EQ(cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack), rset.columnString("STATUS"));

    ASSERT_FALSE(rset.next());
  }
  {
    // The counters hold nothing, and no file is deleted. The request is not complete.
    const auto repackInfoMidway = db.getRepackInfo(vid);
    ASSERT_EQ(0u, repackInfoMidway.archivedFiles);
    ASSERT_EQ(0u, repackInfoMidway.archivedBytes);
  }

  // Now copy 2 also transfers and settles the same way: this is the last copy, so the recovery
  // must complete the whole request.
  jobsB.front()->prepareFailReport("simulated scheduler bookkeeping write failure for copy 2");
  std::vector<SchedulerDatabase::ArchiveJob*> batchB {jobsB.front().get()};
  mountB->failReportBatch(batchB, lc);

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

// The batch version of repackArchiveBookkeepingReportFailureRecoversMultiCopyCorrectly.
// ArchiveMount::failReportBatch() calls
// ArchiveJobQueueRow::failReportBatchExceedRetries(isRepack=true). That function must send
// repack jobs to updateRepackJobSuccess(), as the single-job ArchiveRdbJob::failReport() path
// does. It must not use the user path to ARCHIVE_FAILED_QUEUE. This also holds when both
// copies of a multi-copy request are in one batch call. The batch path moved repack rows to
// REPACK_ARCHIVE_FAILED_QUEUE and did not delete them from REPACK_ARCHIVE_ACTIVE_QUEUE. Every
// row existed two times, and the active copy stayed there for ever. That behaviour also hid
// the risk of an early deletion, because the row never reached ReadyForDeletion through
// updateRepackJobSuccess().
TEST_P(RelationalDBTest, repackArchiveBatchBookkeepingReportFailureRecoversMultiCopyCorrectly) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-BATCHMULTI";
  const std::string tapePoolA = "repackTapePoolBatchMultiA";
  const std::string tapePoolB = "repackTapePoolBatchMultiB";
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
  constexpr uint64_t sizeInBytes = 12000;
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

  auto mountA = createRepackArchiveMount(db, lc, tapePoolA, "V-BATCHMULTI-DESTA");
  auto jobsA = mountA->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsA.size());
  auto mountB = createRepackArchiveMount(db, lc, tapePoolB, "V-BATCHMULTI-DESTB");
  auto jobsB = mountB->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobsB.size());

  // Both copies' bookkeeping write fails and both land in ONE batch call together: the actual
  // "bunching" this mechanism exists for, not two sequential single-job calls.
  jobsA.front()->prepareFailReport("simulated scheduler bookkeeping write failure for copy 1");
  jobsB.front()->prepareFailReport("simulated scheduler bookkeeping write failure for copy 2");
  std::vector<SchedulerDatabase::ArchiveJob*> batch = {jobsA.front().get(), jobsB.front().get()};
  mountA->failReportBatch(batch, lc);

  {
    // Both copies are ReadyForDeletion, still in REPACK_ARCHIVE_ACTIVE_QUEUE exactly once each -
    // not moved, not duplicated.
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
  {
    // Neither copy was duplicated into REPACK_ARCHIVE_FAILED_QUEUE.
    auto conn = db.getRelationalDB().getConn();
    auto stmt =
      conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_ARCHIVE_FAILED_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
    stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(0u, rset.columnUint64("C"));
  }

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

//------------------------------------------------------------------------------
// Repack retrieve batch failure paths (the isRepack = true branches of
// RetrieveJobQueueRow::failTransferBatchExceedRetries() / failTransferBatchRequeue()).
// Reached in production from RecallReportPacker::flushFailedJobs() -> RetrieveMount::
// failTransferBatch(): a repack retrieve is a real tape read and fails like any other.
//------------------------------------------------------------------------------

// Inserts a repack retrieve job, ready for a mount. Every column that
// RetrieveJobQueueRow::initialize() reads with a NoOpt accessor must hold a value, so the list
// is long. The ALTERNATE_* lists hold one entry, this copy. The real insert does the same for
// a file with one copy, because RetrieveRequest::makeJobRow() adds every job, with the active
// one. That entry also keeps the index of selectNextString() valid on the rotation path.
void insertRepackRetrievePendingJob(cta::rdbms::Conn& conn,
                                    uint64_t repackRequestId,
                                    uint64_t archiveFileId,
                                    const std::string& vid,
                                    const std::string& tapePool,
                                    uint32_t totalRetries,
                                    uint32_t maxTotalRetries,
                                    uint32_t maxRetriesWithinMount) {
  auto stmt = conn.createStmt(R"SQL(
    INSERT INTO REPACK_RETRIEVE_PENDING_QUEUE (
      REPACK_REQUEST_ID, RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID,
      SIZE_IN_BYTES, CREATION_TIME, START_TIME, STORAGE_CLASS, VID, TAPE_POOL, MOUNT_POLICY,
      PRIORITY, MIN_RETRIEVE_REQUEST_AGE, COPY_NB, FSEQ, BLOCK_ID,
      ALTERNATE_VIDS, ALTERNATE_COPY_NBS, ALTERNATE_FSEQS, ALTERNATE_BLOCK_IDS,
      RETRIEVE_REPORT_URL, RETRIEVE_ERROR_REPORT_URL, REQUESTER_NAME, REQUESTER_GROUP, DST_URL,
      RETRIES_WITHIN_MOUNT, TOTAL_RETRIES, LAST_MOUNT_WITH_FAILURE,
      MAX_TOTAL_RETRIES, MAX_RETRIES_WITHIN_MOUNT, TOTAL_REPORT_RETRIES, MAX_REPORT_RETRIES,
      DRIVE, HOST, LOGICAL_LIBRARY,
      DISK_INSTANCE, DISK_FILE_ID, DISK_FILE_OWNER_UID, DISK_FILE_GID, DISK_FILE_PATH, CHECKSUMBLOB,
      REPACK_REARCHIVE_COPY_NBS, REPACK_REARCHIVE_TAPE_POOLS
    ) VALUES (
      :REPACK_REQUEST_ID, :RETRIEVE_REQUEST_ID, 1, :STATUS, :ARCHIVE_FILE_ID,
      1000, 500, :START_TIME, :STORAGE_CLASS, :VID, :TAPE_POOL, 'mountPolicy',
      1, 0, 1, 10, 100,
      :ALT_VIDS, '1', '10', '100',
      'test://retrieve-report-url', 'test://retrieve-error-report-url', 'user', 'group',
      'root://disk/repack-retrieve',
      0, :TOTAL_RETRIES, 0,
      :MAX_TOTAL_RETRIES, :MAX_RETRIES_WITHIN_MOUNT, 0, 2,
      'drive', 'host', 'loglib',
      'diskInstance', :DISK_FILE_ID, 9751, 9752, '/repack/path', :CHECKSUMBLOB,
      '1,2', :REARCHIVE_TAPE_POOLS
    )
  )SQL");
  stmt.bindUint64(":REPACK_REQUEST_ID", repackRequestId);
  stmt.bindUint64(":RETRIEVE_REQUEST_ID", archiveFileId);
  stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToTransfer));
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  stmt.bindUint64(":START_TIME", static_cast<uint64_t>(cta::utils::getCurrentEpochTime()));
  stmt.bindString(":STORAGE_CLASS", s_storageClassName);
  stmt.bindString(":VID", vid);
  // Same value as :VID (the single, self-referencing alternate of a one-copy file): the
  // statement parser rejects a repeated :name, so the second occurrence needs its own.
  stmt.bindString(":ALT_VIDS", vid);
  stmt.bindString(":TAPE_POOL", tapePool);
  stmt.bindString(":DISK_FILE_ID", std::to_string(archiveFileId));
  stmt.bindBlob(":CHECKSUMBLOB", cta::checksum::ChecksumBlob().serialize());
  stmt.bindUint32(":TOTAL_RETRIES", totalRetries);
  stmt.bindUint32(":MAX_TOTAL_RETRIES", maxTotalRetries);
  stmt.bindUint32(":MAX_RETRIES_WITHIN_MOUNT", maxRetriesWithinMount);
  stmt.bindString(":REARCHIVE_TAPE_POOLS", tapePool + "," + tapePool);
  stmt.executeNonQuery();
}

// Creates a repack retrieve mount on vid, as a tape server does. The jobs that the mount
// returns therefore carry isRepack as they do in production.
std::unique_ptr<cta::SchedulerDatabase::RetrieveMount>
createRepackRetrieveMount(cta::RelationalDBTestWrapper& db, cta::log::LogContext& lc, const std::string& vid) {
  using namespace cta;
  auto mountInfo = db.getMountInfo(lc);
  const auto repackVo = db.getRelationalDB().getDefaultRepackVo();
  if (!repackVo) {
    throw cta::exception::Exception("In createRepackRetrieveMount(): no default repack VO configured");
  }
  for (auto& pm : mountInfo->potentialMounts) {
    if (pm.type == common::dataStructures::MountType::Retrieve && pm.vid == vid) {
      // In production the scheduler gives the VO before it creates the mount.
      pm.vo = repackVo->name;
      return mountInfo->createRetrieveMount(pm, "drive", "library", "host");
    }
  }
  throw cta::exception::Exception("In createRepackRetrieveMount(): no Retrieve potential mount for VID " + vid);
}

// A repack retrieve with no more retries. The row must carry the repack failure report status
// in REPACK_RETRIEVE_ACTIVE_QUEUE, which is a REPACK_ table and not a user table.
TEST_P(RelationalDBTest, repackRetrieveFailTransferBatchExceedRetries) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-RETR-EXC";
  const std::string tapePool = "repackRetrPoolExc";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveOnly, mountPolicy);

  constexpr uint64_t archiveFileId = 995001;
  {
    auto conn = db.getRelationalDB().getConn();
    // One retry away from terminal: prepareFailTransfer() takes totalRetries to 1 = maxTotalRetries.
    insertRepackRetrievePendingJob(conn, repackRequestId, archiveFileId, vid, tapePool, 0, 1, 1);
  }

  auto mount = createRepackRetrieveMount(db, lc, vid);
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("simulated terminal repack retrieve failure");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  auto stmt = conn.createStmt("SELECT STATUS, TOTAL_RETRIES FROM REPACK_RETRIEVE_ACTIVE_QUEUE"
                              " WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToReportToRepackForFailure),
            rset.columnString("STATUS"));
  ASSERT_EQ(1u, rset.columnUint64("TOTAL_RETRIES"));
  ASSERT_FALSE(rset.next());
  // The user tables keep their content.
  {
    auto userStmt = conn.createStmt("SELECT COUNT(*) AS C FROM RETRIEVE_ACTIVE_QUEUE");
    auto userRset = userStmt.executeQuery();
    ASSERT_TRUE(userRset.next());
    ASSERT_EQ(0u, userRset.columnUint64("C"));
  }
}

// A failed recall stops one archive job for each entry of REPACK_REARCHIVE_COPY_NBS. The
// expansion counted TOTAL_FILES_TO_ARCHIVE in the same way, one for each copy number to
// rearchive. The sweep for failed retrieves must therefore count
// FAILED_TO_CREATE_ARCHIVE_REQ for each destination copy. A count for each failed row left a
// request with a permanent multi-copy recall failure one below TOTAL_FILES_TO_ARCHIVE. No job
// remained, and the test ARCHIVED + FAILED_TO_ARCHIVE + FAILED_TO_CREATE >=
// TOTAL_FILES_TO_ARCHIVE never passed.
TEST_P(RelationalDBTest, repackRetrieveFailureCreditsPreventedArchiveCopiesPerCopy) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-RETR-PREV";
  const std::string tapePool = "repackRetrPoolPrev";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveAndAddCopies, mountPolicy);

  constexpr uint64_t archiveFileId = 995003;
  {
    auto conn = db.getRelationalDB().getConn();
    // The expansion records one recall and two archive copies for this file.
    // insertRepackRetrievePendingJob() sets REPACK_REARCHIVE_COPY_NBS to '1,2'.
    auto stmt = conn.createStmt(R"SQL(
      UPDATE REPACK_REQUEST_TRACKING
      SET TOTAL_FILES_TO_RETRIEVE = 1,
          TOTAL_FILES_TO_ARCHIVE = 2,
          IS_EXPAND_FINISHED = TRUE
      WHERE REPACK_REQUEST_ID = :REQID
    )SQL");
    stmt.bindUint64(":REQID", repackRequestId);
    stmt.executeNonQuery();
    // One retry away from terminal, exactly as repackRetrieveFailTransferBatchExceedRetries above.
    insertRepackRetrievePendingJob(conn, repackRequestId, archiveFileId, vid, tapePool, 0, 1, 1);
  }

  auto mount = createRepackRetrieveMount(db, lc, vid);
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("simulated terminal repack retrieve failure for a two-copy file");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  // The sweep moves the RJS_ToReportToRepackForFailure row to REPACK_RETRIEVE_FAILED_QUEUE and
  // credits the tracking counters in the same transaction.
  db.getNextFailedRetrieveRepackReportBatch(lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto stmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_RETRIEVE_FAILED_QUEUE");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_EQ(1u, rset.columnUint64("C"));
  }
  {
    auto stmt = conn.createStmt(R"SQL(
      SELECT FAILED_TO_RETRIEVE_FILES, FAILED_TO_RETRIEVE_BYTES, FAILED_TO_CREATE_ARCHIVE_REQ,
             IS_COMPLETE, STATUS
      FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = :REQID
    )SQL");
    stmt.bindUint64(":REQID", repackRequestId);
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    // One failed recall (per file), TWO prevented archive requests (per destination copy).
    ASSERT_EQ(1u, rset.columnUint64("FAILED_TO_RETRIEVE_FILES"));
    ASSERT_EQ(1000u, rset.columnUint64("FAILED_TO_RETRIEVE_BYTES"));
    ASSERT_EQ(2u, rset.columnUint64("FAILED_TO_CREATE_ARCHIVE_REQ"));
    // Both counters now agree, so the request settles. The archive side gives 0 + 0 + 2 >= 2,
    // and the retrieve side gives 0 + 1 >= 1. A count for each file stopped the request here.
    ASSERT_TRUE(rset.columnBool("IS_COMPLETE"));
    ASSERT_EQ(cta::to_string(cta::schedulerdb::RepackJobStatus::RRS_Failed), rset.columnString("STATUS"));
  }
}

// A repack retrieve with retries left. The row returns to REPACK_RETRIEVE_PENDING_QUEUE. The
// REPACK_REARCHIVE_* columns must survive that move. Only the repack branch of the requeue
// INSERT writes them. The later change from retrieve to archive needs them for the archive
// routes and for REQUEST_JOB_COUNT.
TEST_P(RelationalDBTest, repackRetrieveFailTransferBatchRequeuePreservesRearchiveColumns) {
  using namespace cta;

  auto logger = makeLogger();
  cta::log::LogContext lc(*logger);
  auto& db = getDb();

  const std::string vid = "V-REPACK-RETR-RQ";
  const std::string tapePool = "repackRetrPoolRq";
  auto mountPolicy = makeMountPolicy(1000);
  const uint64_t repackRequestId =
    queueRepackAndGetId(db, lc, vid, common::dataStructures::RepackInfo::Type::MoveAndAddCopies, mountPolicy);

  constexpr uint64_t archiveFileId = 995002;
  {
    auto conn = db.getRelationalDB().getConn();
    // Plenty of budget left, within-mount included: this failure must requeue and keep its mount.
    insertRepackRetrievePendingJob(conn, repackRequestId, archiveFileId, vid, tapePool, 0, 3, 3);
  }

  auto mount = createRepackRetrieveMount(db, lc, vid);
  auto jobs = mount->getNextJobBatch(1, 1'000'000, lc);
  ASSERT_EQ(1u, jobs.size());

  jobs.front()->prepareFailTransfer("simulated transient repack retrieve failure");
  std::vector<SchedulerDatabase::RetrieveJob*> batch = {jobs.front().get()};
  mount->failTransferBatch(batch, lc);

  auto conn = db.getRelationalDB().getConn();
  {
    auto activeStmt = conn.createStmt("SELECT COUNT(*) AS C FROM REPACK_RETRIEVE_ACTIVE_QUEUE");
    auto activeRset = activeStmt.executeQuery();
    ASSERT_TRUE(activeRset.next());
    ASSERT_EQ(0u, activeRset.columnUint64("C"));
  }
  auto stmt = conn.createStmt("SELECT STATUS, TOTAL_RETRIES, RETRIES_WITHIN_MOUNT, REPACK_REQUEST_ID,"
                              " REPACK_REARCHIVE_COPY_NBS, REPACK_REARCHIVE_TAPE_POOLS"
                              " FROM REPACK_RETRIEVE_PENDING_QUEUE WHERE ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID");
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileId);
  auto rset = stmt.executeQuery();
  ASSERT_TRUE(rset.next());
  ASSERT_EQ(cta::to_string(cta::schedulerdb::RetrieveJobStatus::RJS_ToTransfer), rset.columnString("STATUS"));
  ASSERT_EQ(1u, rset.columnUint64("TOTAL_RETRIES"));
  ASSERT_EQ(1u, rset.columnUint64("RETRIES_WITHIN_MOUNT"));
  ASSERT_EQ(repackRequestId, rset.columnUint64("REPACK_REQUEST_ID"));
  ASSERT_EQ("1,2", rset.columnString("REPACK_REARCHIVE_COPY_NBS"));
  ASSERT_EQ(tapePool + "," + tapePool, rset.columnString("REPACK_REARCHIVE_TAPE_POOLS"));
  ASSERT_FALSE(rset.next());
}

}  // namespace unitTests
