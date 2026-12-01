/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "RecallTaskInjector.hpp"

#include "DiskWriteThreadPool.hpp"
#include "TapeReadSingleThread.hpp"
#include "catalogue/dummy/DummyCatalogue.hpp"
#include "common/exception/NotImplementedException.hpp"
#include "common/log/DummyLogger.hpp"
#include "common/log/StringLogger.hpp"
#include "mediachanger/MediaChangerFacade.hpp"
#include "scheduler/SchedulerDatabase.hpp"
#include "scheduler/testingMocks/MockRetrieveMount.hpp"
#include "taped/drive/FakeDrive.hpp"

#include <gtest/gtest.h>

using namespace cta::tape::daemon;
using namespace cta::tape;

namespace unitTests {
// Keep test helpers local: other test files define different mocks with the same names.
namespace {
const int blockSize = 4096;

class cta_tape_daemonTest : public ::testing::Test {
protected:
  void SetUp() {}

  void TearDown() {}

};  // class cta_tape_daemonTest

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
};

class FakeDiskWriteThreadPool : public DiskWriteThreadPool {
public:
  using DiskWriteThreadPool::m_tasks;

  FakeDiskWriteThreadPool(RecallReportPacker& rrp, TapeSessionTracker& tracker, cta::log::LogContext& lc)
      : DiskWriteThreadPool(1, rrp, tracker, lc, 0) {}

  virtual ~FakeDiskWriteThreadPool() {};
};

class FakeSingleTapeReadThread : public TapeSingleThreadInterface<TapeReadTask> {
public:
  using TapeSingleThreadInterface<TapeReadTask>::m_tasks;

  FakeSingleTapeReadThread(drive::DriveInterface& drive,
                           cta::mediachanger::MediaChangerFacade& mc,
                           TapeSessionTracker& tracker,
                           const daemon::VolumeInfo& volInfo,
                           const uint32_t tapeLoadTimeout,
                           cta::log::LogContext& lc)
      : TapeSingleThreadInterface<TapeReadTask>(drive, mc, tracker, volInfo, lc, false, "", tapeLoadTimeout) {}

  ~FakeSingleTapeReadThread() {
    const unsigned int size = m_tasks.size();
    for (unsigned int i = 0; i < size; ++i) {
      delete m_tasks.pop();
    }
  }

  virtual void run() { m_tasks.push(nullptr); }

  virtual void push(TapeReadTask* t) { m_tasks.push(t); }

  virtual void countTapeAlert(uint16_t tapeAlertCode) {};

protected:
  virtual void logSCSIMetrics() {};
};

class RequeueTrackingMount : public cta::MockRetrieveMount {
public:
  using MockRetrieveMount::MockRetrieveMount;

  void requeueJobBatch(std::vector<std::unique_ptr<cta::RetrieveJob>>& jobs, cta::log::LogContext&) override {
    for (auto& job : jobs) {
      m_requeuedJobs.emplace_back(std::move(job));
    }
    jobs.clear();
  }

  std::vector<std::unique_ptr<cta::RetrieveJob>> m_requeuedJobs;
};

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

}  // namespace

TEST_F(cta_tape_daemonTest, RecallTaskInjectorNominal) {
  const int nbJobs = 15;
  const int maxNbJobsInjectedAtOnce = 6;
  cta::log::StringLogger log("dummy", "cta_tape_daemon_RecallTaskInjectorTest", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  RecallMemoryManager mm(50U, 50U, lc);
  cta::tape::drive::FakeDrive drive;

  auto catalogue = cta::catalogue::DummyCatalogue();
  cta::MockRetrieveMount trm(catalogue);
  trm.createRetrieveJobs(nbJobs);
  //EXPECT_CALL(trm, internalGetNextJob()).Times(nbJobs+1);

  TapeSessionTracker tracker;
  std::unique_ptr<cta::SchedulerDatabase::RetrieveMount> dbrm(new TestingDatabaseRetrieveMount());
  MockRecallReportPacker mrrp(&trm, lc, tracker);
  FakeDiskWriteThreadPool diskWrite(mrrp, tracker, lc);
  cta::log::DummyLogger dummyLog("dummy", "dummy");
  cta::mediachanger::RmcProxy rmcProxy;
  cta::mediachanger::MediaChangerFacade mc(rmcProxy, dummyLog);
  cta::tape::daemon::VolumeInfo volume;
  volume.vid = "V12345";
  volume.mountType = cta::common::dataStructures::MountType::Retrieve;
  FakeSingleTapeReadThread tapeRead(drive, mc, tracker, volume, 60, lc);
  daemon::RecallTaskInjector rti(mm, tapeRead, diskWrite, drive, trm, maxNbJobsInjectedAtOnce, blockSize, tracker, lc);

  ASSERT_EQ(WorkFetchResult::WorkAvailable, rti.synchronousFetch());

  //Jobs are no longer injected at synchronousFetch, only when the threads start
  //ASSERT_EQ(maxNbJobsInjectedAtOnce, diskWrite.m_tasks.size());
  //ASSERT_EQ(maxNbJobsInjectedAtOnce, tapeRead.m_tasks.size());

  rti.startThreads();
  rti.requestInjection(false);
  rti.requestInjection(true);
  rti.finish();
  ASSERT_NO_THROW(rti.waitThreads());
  ASSERT_EQ(nbJobs + 1, trm.getJobs);

  //pushed nbFile*2 files + 1 end of work
  ASSERT_EQ(nbJobs + 1, diskWrite.m_tasks.size());
  ASSERT_EQ(nbJobs + 1, tapeRead.m_tasks.size());

  for (int i = 0; i < nbJobs; ++i) {
    delete diskWrite.m_tasks.pop();
    delete tapeRead.m_tasks.pop();
  }

  for (int i = 0; i < 1; ++i) {
    DiskWriteTask* diskWriteTask = diskWrite.m_tasks.pop();
    TapeReadTask* tapeReadTask = tapeRead.m_tasks.pop();

    //static_cast is needed otherwise compilation fails on SL5 with a raw nullptr
    ASSERT_EQ(static_cast<DiskWriteTask*>(nullptr), diskWriteTask);
    ASSERT_EQ(static_cast<TapeReadTask*>(nullptr), tapeReadTask);
    delete diskWriteTask;
    delete tapeReadTask;
  }
}

TEST_F(cta_tape_daemonTest, RecallTaskInjectorDrainBeforeFetch) {
  const int nbJobs = 15;
  const int maxNbJobsInjectedAtOnce = 6;
  cta::log::StringLogger log("dummy", "cta_tape_daemon_RecallTaskInjectorTest", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  RecallMemoryManager mm(50U, 50U, lc);
  cta::tape::drive::FakeDrive drive;

  auto catalogue = cta::catalogue::DummyCatalogue();
  cta::MockRetrieveMount trm(catalogue);
  trm.createRetrieveJobs(nbJobs);

  TapeSessionTracker tracker;
  MockRecallReportPacker mrrp(&trm, lc, tracker);
  FakeDiskWriteThreadPool diskWrite(mrrp, tracker, lc);
  cta::log::DummyLogger dummyLog("dummy", "dummy");
  cta::mediachanger::RmcProxy rmcProxy;
  cta::mediachanger::MediaChangerFacade mc(rmcProxy, dummyLog);
  cta::tape::daemon::VolumeInfo volume;
  volume.vid = "V12345";
  volume.mountType = cta::common::dataStructures::MountType::Retrieve;
  FakeSingleTapeReadThread tapeRead(drive, mc, tracker, volume, 60, lc);
  std::stop_source drain;
  daemon::RecallTaskInjector
    rti(mm, tapeRead, diskWrite, drive, trm, maxNbJobsInjectedAtOnce, blockSize, tracker, lc, drain.get_token());

  drain.request_stop();
  EXPECT_EQ(WorkFetchResult::StopRequested, rti.synchronousFetch());
  EXPECT_EQ(0, trm.getJobs);
  EXPECT_FALSE(tracker.hasFailures());
}

TEST_F(cta_tape_daemonTest, RecallTaskInjectorDrainWakesWorker) {
  for (const bool producerAlreadyFinished : {false, true}) {
    const int nbJobs = 15;
    const int maxNbJobsInjectedAtOnce = 6;
    cta::log::StringLogger log("dummy", "cta_tape_daemon_RecallTaskInjectorTest", cta::log::DEBUG);
    cta::log::LogContext lc(log);
    RecallMemoryManager mm(50U, 50U, lc);
    cta::tape::drive::FakeDrive drive;

    auto catalogue = cta::catalogue::DummyCatalogue();
    RequeueTrackingMount trm(catalogue);
    trm.createRetrieveJobs(nbJobs);

    TapeSessionTracker tracker;
    MockRecallReportPacker mrrp(&trm, lc, tracker);
    FakeDiskWriteThreadPool diskWrite(mrrp, tracker, lc);
    cta::log::DummyLogger dummyLog("dummy", "dummy");
    cta::mediachanger::RmcProxy rmcProxy;
    cta::mediachanger::MediaChangerFacade mc(rmcProxy, dummyLog);
    cta::tape::daemon::VolumeInfo volume;
    volume.vid = "V12345";
    volume.mountType = cta::common::dataStructures::MountType::Retrieve;
    FakeSingleTapeReadThread tapeRead(drive, mc, tracker, volume, 60, lc);
    std::stop_source drain;
    daemon::RecallTaskInjector
      rti(mm, tapeRead, diskWrite, drive, trm, maxNbJobsInjectedAtOnce, blockSize, tracker, lc, drain.get_token());

    ASSERT_EQ(WorkFetchResult::WorkAvailable, rti.synchronousFetch());
    const int fetchedJobs = trm.getJobs;
    if (producerAlreadyFinished) {
      // Queue finish before the callback wakeup to exercise the terminal-notification race.
      rti.finish();
      drain.request_stop();
    }
    rti.startThreads();

    // Consume initial work without requesting replenishment, leaving the injector waiting.
    for (int i = 0; i < (producerAlreadyFinished ? 0 : fetchedJobs); ++i) {
      auto* tapeTask = tapeRead.m_tasks.pop();
      auto* diskTask = diskWrite.m_tasks.pop();
      EXPECT_NE(nullptr, tapeTask);
      EXPECT_NE(nullptr, diskTask);
      delete diskTask;
      delete tapeTask;
    }
    drain.request_stop();
    EXPECT_FALSE(drain.request_stop());
    EXPECT_EQ(nullptr, tapeRead.m_tasks.pop());
    EXPECT_EQ(nullptr, diskWrite.m_tasks.pop());
    if (!producerAlreadyFinished) {
      rti.finish();
    }
    rti.waitThreads();
    EXPECT_EQ(fetchedJobs, trm.getJobs);
    EXPECT_EQ(producerAlreadyFinished ? fetchedJobs : 0, trm.m_requeuedJobs.size());
    EXPECT_FALSE(tracker.hasFailures());
  }
}

// Return uninjected jobs while preserving tasks already handed to the workers.
TEST_F(cta_tape_daemonTest, RecallTaskInjectorRequeuesRetainedJobs) {
  for (const bool stopDuringFetch : {false, true}) {
    const int nbJobs = 15;
    const int maxNbJobsInjectedAtOnce = 6;
    cta::log::StringLogger log("dummy", "cta_tape_daemon_RecallTaskInjectorTest", cta::log::DEBUG);
    cta::log::LogContext lc(log);
    RecallMemoryManager mm(50U, 50U, lc);
    cta::tape::drive::FakeDrive drive;

    auto catalogue = cta::catalogue::DummyCatalogue();
    std::stop_source drain;

    class DrainingMount : public RequeueTrackingMount {
    public:
      DrainingMount(cta::catalogue::Catalogue& catalogue, std::stop_source& drain, bool stopDuringFetch)
          : RequeueTrackingMount(catalogue),
            m_drain(drain),
            m_stopDuringFetch(stopDuringFetch) {}

      std::list<std::unique_ptr<cta::RetrieveJob>>
      getNextJobBatch(uint64_t files, uint64_t bytes, cta::log::LogContext& lc) override {
        auto jobs = MockRetrieveMount::getNextJobBatch(files, bytes, lc);
        m_firstFetchedJob = jobs.front().get();
        // Force the acquired backlog to require multiple injection batches.
        for (auto& job : jobs) {
          job->archiveFile.fileSize = blockSize;
        }
        if (m_stopDuringFetch) {
          m_drain.request_stop();
        }
        return jobs;
      }

      cta::RetrieveJob* m_firstFetchedJob = nullptr;

    private:
      std::stop_source& m_drain;
      bool m_stopDuringFetch;
    } trm(catalogue, drain, stopDuringFetch);

    trm.createRetrieveJobs(nbJobs);

    TapeSessionTracker tracker;
    MockRecallReportPacker mrrp(&trm, lc, tracker);
    FakeDiskWriteThreadPool diskWrite(mrrp, tracker, lc);
    cta::log::DummyLogger dummyLog("dummy", "dummy");
    cta::mediachanger::RmcProxy rmcProxy;
    cta::mediachanger::MediaChangerFacade mc(rmcProxy, dummyLog);
    cta::tape::daemon::VolumeInfo volume;
    volume.vid = "V12345";
    volume.mountType = cta::common::dataStructures::MountType::Retrieve;
    FakeSingleTapeReadThread tapeRead(drive, mc, tracker, volume, 60, lc);
    daemon::RecallTaskInjector
      rti(mm, tapeRead, diskWrite, drive, trm, maxNbJobsInjectedAtOnce, blockSize, tracker, lc, drain.get_token());

    EXPECT_EQ(stopDuringFetch ? WorkFetchResult::StopRequested : WorkFetchResult::WorkAvailable,
              rti.synchronousFetch());

    const int fetchedJobs = trm.getJobs;
    EXPECT_EQ(maxNbJobsInjectedAtOnce, fetchedJobs);
    rti.startThreads();

    if (!stopDuringFetch) {
      // Only one file fits the injection byte limit; the other five remain retained.
      auto* tapeTask = tapeRead.m_tasks.pop();
      auto* diskTask = diskWrite.m_tasks.pop();
      EXPECT_NE(nullptr, tapeTask);
      EXPECT_NE(nullptr, diskTask);
      drain.request_stop();
      delete diskTask;
      delete tapeTask;
    }
    rti.waitForFirstTasksInjectedPromise();
    EXPECT_EQ(nullptr, tapeRead.m_tasks.pop());
    EXPECT_EQ(nullptr, diskWrite.m_tasks.pop());
    rti.finish();
    rti.waitThreads();
    // Repeated stop handling must neither fetch again nor return any job twice.
    EXPECT_EQ(WorkFetchResult::StopRequested, rti.synchronousFetch());
    EXPECT_EQ(fetchedJobs, trm.getJobs);
    if (!stopDuringFetch) {
      for (const auto& job : trm.m_requeuedJobs) {
        EXPECT_NE(trm.m_firstFetchedJob, job.get());
      }
    }
    EXPECT_EQ(fetchedJobs - (stopDuringFetch ? 0 : 1), trm.m_requeuedJobs.size());
    EXPECT_FALSE(tracker.hasFailures());
  }
}

TEST_F(cta_tape_daemonTest, RecallTaskInjectorNoFiles) {
  cta::log::StringLogger log("dummy", "cta_tape_daemon_RecallTaskInjectorTest", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  RecallMemoryManager mm(50U, 50U, lc);
  cta::tape::drive::FakeDrive drive;
  auto catalogue = cta::catalogue::DummyCatalogue();
  cta::MockRetrieveMount trm(catalogue);
  trm.createRetrieveJobs(0);
  //EXPECT_CALL(trm, internalGetNextJob()).Times(1); //no work: single call to getnextjob

  TapeSessionTracker tracker;
  std::unique_ptr<cta::SchedulerDatabase::RetrieveMount> dbrm(new TestingDatabaseRetrieveMount());
  MockRecallReportPacker mrrp(&trm, lc, tracker);
  FakeDiskWriteThreadPool diskWrite(mrrp, tracker, lc);
  cta::log::DummyLogger dummyLog("dummy", "dummy");
  cta::mediachanger::RmcProxy rmcProxy;
  cta::mediachanger::MediaChangerFacade mc(rmcProxy, dummyLog);
  cta::tape::daemon::VolumeInfo volume;
  volume.vid = "V12345";
  volume.mountType = cta::common::dataStructures::MountType::Retrieve;
  FakeSingleTapeReadThread tapeRead(drive, mc, tracker, volume, 60, lc);
  daemon::RecallTaskInjector rti(mm, tapeRead, diskWrite, drive, trm, 6, blockSize, tracker, lc);

  ASSERT_EQ(WorkFetchResult::NoWork, rti.synchronousFetch());
  ASSERT_EQ(0U, diskWrite.m_tasks.size());
  ASSERT_EQ(0U, tapeRead.m_tasks.size());
  ASSERT_EQ(1, trm.getJobs);
}
}  // namespace unitTests
