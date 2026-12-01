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
#include "taped/session/ReportPackerInterface.hpp"
#include "taped/session/archive/MigrationMemoryManager.hpp"
#include "taped/session/pipeline/MemBlock.hpp"

#include <gtest/gtest.h>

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
  TestingRetrieveJob()
      : cta::RetrieveJob(nullptr,
                         cta::common::dataStructures::RetrieveRequest(),
                         cta::common::dataStructures::ArchiveFile(),
                         1,
                         cta::PositioningMethod::ByBlock) {}
};

using namespace cta::tape::daemon;
using namespace cta::tape::client;

struct MockRecallReportPacker : public RecallReportPacker {
  void reportCompletedJob(std::unique_ptr<cta::RetrieveJob> successfulRetrieveJob, cta::log::LogContext& lc) override {
    cta::threading::MutexLocker ml(m_mutex);
    completeJobs++;
  }

  void reportFailedJob(std::unique_ptr<cta::RetrieveJob> failedRetrieveJob,
                       const cta::exception::Exception& ex,
                       cta::log::LogContext& lc,
                       RecordedFailure recordedFailure) override {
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

struct MockTaskInjector : public RecallTaskInjector {
  MOCK_METHOD(void, requestInjection, (bool lastCall), (override));
};

}  // namespace

TEST(cta_tape_daemon, DiskWriteThreadPoolTest) {
  using ::testing::_;

  cta::log::StringLogger log("dummy", "cta_tape_daemon_DiskWriteThreadPoolTest", cta::log::DEBUG);
  cta::log::LogContext lc(log);

  std::unique_ptr<cta::SchedulerDatabase::RetrieveMount> dbrm(new TestingDatabaseRetrieveMount);
  std::unique_ptr<cta::catalogue::Catalogue> catalogue(new cta::catalogue::DummyCatalogue);
  TestingRetrieveMount trm(*catalogue, std::move(dbrm));
  TapeSessionTracker tracker;
  MockRecallReportPacker report(&trm, lc, tracker);

  RecallMemoryManager mm(10, 100, lc);

  DiskWriteThreadPool dwtp(2, report, tracker, lc, 0);
  dwtp.startThreads();
  report.setTapeDone();

  for (int i = 0; i < 5; ++i) {
    std::unique_ptr<TestingRetrieveJob> fileToRecall(new TestingRetrieveJob());
    fileToRecall->retrieveRequest.archiveFileID = i + 1;
    fileToRecall->retrieveRequest.dstURL = "/dev/null";
    fileToRecall->selectedCopyNb = 1;
    cta::common::dataStructures::TapeFile tf;
    tf.copyNb = 1;
    fileToRecall->archiveFile.tapeFiles.push_back(tf);
    fileToRecall->selectedTapeFile().blockId = 1;
    DiskWriteTask* t = new DiskWriteTask(fileToRecall.release(), mm);
    MemBlock* mb = mm.getFreeBlock();
    mb->m_fileid = i + 1;
    mb->m_fileBlock = 0;
    t->pushDataBlock(mb);
    t->pushDataBlock(nullptr);
    dwtp.push(t);
  }

  dwtp.finish();
  dwtp.waitThreads();
  ASSERT_EQ(5, report.completeJobs);
  ASSERT_EQ(1, report.endSessions);
}

}  // namespace unitTests
