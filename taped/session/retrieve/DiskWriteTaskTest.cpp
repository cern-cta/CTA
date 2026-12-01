/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#include "DiskWriteThreadPool.hpp"
#include "RecallReportPacker.hpp"
#include "RecallTaskInjector.hpp"
#include "catalogue/dummy/DummyCatalogue.hpp"
#include "common/exception/NotImplementedException.hpp"
#include "common/log/LogContext.hpp"
#include "common/log/StringLogger.hpp"
#include "scheduler/Scheduler.hpp"
#include "scheduler/SchedulerDatabase.hpp"
#include "scheduler/testingMocks/MockRetrieveMount.hpp"
#include "taped/session/ReportPackerInterface.hpp"
#include "taped/session/archive/MigrationMemoryManager.hpp"
#include "taped/session/pipeline/MemBlock.hpp"

#include <chrono>
#include <future>
#include <gtest/gtest.h>
#include <memory>

namespace unitTests {
// Keep test helpers local: other test files define different mocks with the same names.
namespace {
class TestingDatabaseRetrieveMount : public cta::SchedulerDatabase::RetrieveMount {
  const MountInfo& getMountInfo() override { throw cta::exception::NotImplementedException(); }

  std::list<std::unique_ptr<cta::SchedulerDatabase::RetrieveJob>>
  getNextJobBatch(uint64_t filesRequested, uint64_t bytesRequested, cta::log::LogContext& logContext) override {
    throw cta::exception::NotImplementedException();
  }

  void reportTapeSessionState(cta::common::dataStructures::TapeSessionState state, time_t reportTime) override {
    throw cta::exception::NotImplementedException();
  }

  void setTapeSessionStats(const cta::tape::daemon::TapeTransferStats& stats) override {
    throw cta::exception::NotImplementedException();
  }

  void setJobBatchTransferred(std::list<std::unique_ptr<cta::SchedulerDatabase::RetrieveJob>>& jobsBatch,
                              cta::log::LogContext& lc) override {
    throw cta::exception::NotImplementedException();
  }

  void flushAsyncSuccessReports(std::list<cta::SchedulerDatabase::RetrieveJob*>& jobsBatch,
                                cta::log::LogContext& lc) override {
    throw cta::exception::NotImplementedException();
  }

  void addDiskSystemToSkip(const cta::SchedulerDatabase::RetrieveMount::DiskSystemToSkip& diskSystemToSkip) override {
    throw cta::exception::NotImplementedException();
  }

  void requeueJobBatch(std::list<std::unique_ptr<cta::SchedulerDatabase::RetrieveJob>>& jobBatch,
                       cta::log::LogContext& logContext) override {
    throw cta::exception::NotImplementedException();
  }

  uint64_t requeueJobBatch(const std::list<std::string>& jobIDsList, cta::log::LogContext& logContext) const override {
    throw cta::exception::NotImplementedException();
  }

  void putQueueToSleep(const std::string& diskSystemName,
                       const uint64_t sleepTime,
                       cta::log::LogContext& logContext) override {
    throw cta::exception::NotImplementedException();
  }

#ifdef CTA_PGSCHED
  void failTransferBatch(std::vector<cta::SchedulerDatabase::RetrieveJob*>& batch, cta::log::LogContext& lc) override {
    throw cta::exception::NotImplementedException();
  }

  // Called unconditionally when a report packer session ends: must be a harmless no-op.
  void releaseSameMountRequeues(cta::log::LogContext&) override {}
#endif  // CTA_PGSCHED
};

class TestingRetrieveMount : public cta::RetrieveMount {
public:
  TestingRetrieveMount(cta::catalogue::Catalogue& catalogue,
                       std::unique_ptr<cta::SchedulerDatabase::RetrieveMount> dbrm)
      : RetrieveMount(catalogue, std::move(dbrm)) {}
};

class TestingRetrieveJob : public cta::RetrieveJob {
public:
  TestingRetrieveJob(cta::RetrieveMount& rm)
      : cta::RetrieveJob(&rm,
                         cta::common::dataStructures::RetrieveRequest(),
                         cta::common::dataStructures::ArchiveFile(),
                         1,
                         cta::PositioningMethod::ByBlock) {}
};

using namespace cta::tape::daemon;
using namespace cta::tape::client;
using namespace cta::disk;

struct MockRecallReportPacker : public RecallReportPacker {
  void reportCompletedJob(std::unique_ptr<cta::RetrieveJob> successfulRetrieveJob, cta::log::LogContext& lc) override {
    cta::threading::MutexLocker ml(m_mutex);
    completeJobs++;
  }

  void reportFailedJob(std::unique_ptr<cta::RetrieveJob> failedRetrieveJob,
                       const cta::exception::Exception& ex,
                       cta::log::LogContext& lc,
                       RecordedFailure recordedFailure) override {
    EXPECT_TRUE(recordedFailure.belongsTo(m_tapeSessionTracker));
    cta::threading::MutexLocker ml(m_mutex);
    failedJobs++;
  }

  void disableBulk() override {}

  void reportEndOfSession(cta::log::LogContext& lc) override {
    cta::threading::MutexLocker ml(m_mutex);
    endSessions++;
  }

  void reportEndOfSessionWithErrors(const std::string& msg, cta::log::LogContext& lc) override {
    cta::threading::MutexLocker ml(m_mutex);
    endSessionsWithError++;
  }

  void setDiskDone() override {
    cta::threading::MutexLocker mutexLocker(m_mutex);
    m_diskThreadComplete = true;
  }

  void setTapeDone() override {
    cta::threading::MutexLocker mutexLocker(m_mutex);
    m_tapeThreadComplete = true;
  }

  bool allThreadsDone() override {
    cta::threading::MutexLocker mutexLocker(m_mutex);
    return m_tapeThreadComplete && m_diskThreadComplete;
  }

  MockRecallReportPacker(cta::RetrieveMount* rm, cta::log::LogContext lc, TapeSessionTracker& tracker)
      : RecallReportPacker(rm, lc, tracker),
        completeJobs(0),
        failedJobs(0),
        endSessions(0),
        endSessionsWithError(0) {}

  cta::threading::Mutex m_mutex;
  int completeJobs;
  int failedJobs;
  int endSessions;
  int endSessionsWithError;
  bool m_tapeThreadComplete = false;
  bool m_diskThreadComplete = false;
};

/// Disk file that accepts every write but fails on close, as when EOS rejects a replica with the wrong checksum.
class CloseFailingWriteFile : public WriteFile {
public:
  CloseFailingWriteFile() { m_URL = "root://test/close-failing"; }

  void write(const void* data, const size_t size) override {}

  void close() override { throw cta::exception::Exception("Close rejected by the disk system"); }
};

class CloseFailingFileFactory : public DiskFileFactory {
public:
  CloseFailingFileFactory() : DiskFileFactory(0) {}

  WriteFile* createWriteFile(const std::string& path) override { return new CloseFailingWriteFile(); }
};

}  // namespace

TEST(cta_tape_daemon, DiskWriteTaskFailedBlock) {
  using ::testing::_;

  cta::log::StringLogger log("dummy", "cta_tape_daemon_DiskWriteTaskFailedBlock", cta::log::DEBUG);
  cta::log::LogContext lc(log);

  std::unique_ptr<cta::SchedulerDatabase::RetrieveMount> dbrm(new TestingDatabaseRetrieveMount());
  std::unique_ptr<cta::catalogue::Catalogue> catalogue(new cta::catalogue::DummyCatalogue);
  TestingRetrieveMount trm(*catalogue, std::move(dbrm));
  TapeSessionTracker tracker;
  MockRecallReportPacker report(&trm, lc, tracker);
  RecallMemoryManager mm(10, 100, lc);
  DiskFileFactory fileFactory(0);

  cta::MockRetrieveMount mrm(*catalogue);
  std::unique_ptr<TestingRetrieveJob> fileToRecall(new TestingRetrieveJob(mrm));
  fileToRecall->retrieveRequest.archiveFileID = 1;
  fileToRecall->selectedCopyNb = 1;
  cta::common::dataStructures::TapeFile tf;
  tf.copyNb = 1;
  fileToRecall->archiveFile.tapeFiles.push_back(tf);
  DiskWriteTask t(fileToRecall.release(), mm);
  for (int i = 0; i < 6; ++i) {
    MemBlock* mb = mm.getFreeBlock();
    mb->m_fileid = 0;
    mb->m_fileBlock = i;
    if (5 == i) {
      mb->markAsFailed("Test error", tracker.recordFailure(TapeSessionFailure::TapeReadData));
    }
    t.pushDataBlock(mb);
  }
  MemBlock* mb = mm.getFreeBlock();

  t.pushDataBlock(mb);
  t.pushDataBlock(nullptr);
  t.execute(report, lc, fileFactory, tracker, 0);
  ASSERT_EQ(1, report.failedJobs);
  // An unrelated error recorded while preparing later blocks must not suppress this file's mismatch.
  EXPECT_EQ(1, tracker.outcomeSnapshot().failures[static_cast<size_t>(TapeSessionFailure::TapeReadData)]);
  EXPECT_EQ(1, tracker.outcomeSnapshot().failures[static_cast<size_t>(TapeSessionFailure::UnclassifiedFile)]);
}

TEST(cta_tape_daemon, UpstreamFailureIsNotCountedAgain) {
  cta::log::StringLogger log("dummy", "upstreamFailure", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  std::unique_ptr<cta::SchedulerDatabase::RetrieveMount> dbrm(new TestingDatabaseRetrieveMount());
  cta::catalogue::DummyCatalogue catalogue;
  TestingRetrieveMount mount(catalogue, std::move(dbrm));
  TapeSessionTracker tracker;
  MockRecallReportPacker report(&mount, lc, tracker);
  RecallMemoryManager memory(2, 100, lc);
  DiskFileFactory factory(0);
  cta::MockRetrieveMount jobMount(catalogue);
  auto job = std::make_unique<TestingRetrieveJob>(jobMount);
  job->retrieveRequest.archiveFileID = 1;
  job->selectedCopyNb = 1;
  cta::common::dataStructures::TapeFile tapeFile;
  tapeFile.copyNb = 1;
  job->archiveFile.tapeFiles.push_back(tapeFile);
  DiskWriteTask task(job.release(), memory);
  tracker.recordFailure(TapeSessionFailure::DiskRead);  // Unrelated earlier failure.
  auto* block = memory.getFreeBlock();
  block->m_fileid = 1;
  block->markAsFailed("upstream read failed", tracker.recordFailure(TapeSessionFailure::TapeReadData));
  task.pushDataBlock(block);
  task.pushDataBlock(nullptr);

  EXPECT_FALSE(task.execute(report, lc, factory, tracker, 0));
  EXPECT_EQ(1, report.failedJobs);
  EXPECT_EQ(1, tracker.outcomeSnapshot().failures[static_cast<size_t>(TapeSessionFailure::TapeReadData)]);
  EXPECT_EQ(1, tracker.outcomeSnapshot().failures[static_cast<size_t>(TapeSessionFailure::DiskRead)]);
  EXPECT_EQ(0, tracker.outcomeSnapshot().failures[static_cast<size_t>(TapeSessionFailure::UnclassifiedFile)]);
}

TEST(cta_tape_daemon, DiskWriteTaskCloseFailureIsReported) {
  cta::log::StringLogger log("dummy", "closeFailure", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  std::unique_ptr<cta::SchedulerDatabase::RetrieveMount> dbrm(new TestingDatabaseRetrieveMount());
  cta::catalogue::DummyCatalogue catalogue;
  TestingRetrieveMount mount(catalogue, std::move(dbrm));
  TapeSessionTracker tracker;
  MockRecallReportPacker report(&mount, lc, tracker);
  RecallMemoryManager memory(2, 100, lc);
  CloseFailingFileFactory factory;
  cta::MockRetrieveMount jobMount(catalogue);
  auto job = std::make_unique<TestingRetrieveJob>(jobMount);
  job->retrieveRequest.archiveFileID = 1;
  job->selectedCopyNb = 1;
  cta::common::dataStructures::TapeFile tapeFile;
  tapeFile.copyNb = 1;
  job->archiveFile.tapeFiles.push_back(tapeFile);
  DiskWriteTask task(job.release(), memory);
  auto* block = memory.getFreeBlock();
  block->m_fileid = 1;
  block->m_fileBlock = 0;
  task.pushDataBlock(block);
  task.pushDataBlock(nullptr);

  // The close fails after the end-of-file marker has been consumed; the task must not wait for another one.
  auto result = std::async(std::launch::async, [&] { return task.execute(report, lc, factory, tracker, 0); });
  if (result.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
    task.pushDataBlock(nullptr);  // Unblock the task so the test can fail instead of hanging.
    result.wait();
    FAIL() << "DiskWriteTask::execute() did not return after the disk file failed to close";
  }
  EXPECT_FALSE(result.get());
  EXPECT_EQ(1, report.failedJobs);
  EXPECT_EQ(0, report.completeJobs);
  EXPECT_EQ(1, tracker.outcomeSnapshot().failures[static_cast<size_t>(TapeSessionFailure::DiskCloseAfterWrite)]);
}

}  // namespace unitTests
