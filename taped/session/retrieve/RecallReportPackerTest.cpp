/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "RecallReportPacker.hpp"

#include "catalogue/dummy/DummyCatalogue.hpp"
#include "common/exception/Exception.hpp"
#include "common/log/StringLogger.hpp"
#include "scheduler/testingMocks/MockRetrieveJob.hpp"
#include "scheduler/testingMocks/MockRetrieveMount.hpp"

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <stdexcept>

using ::testing::_;
using ::testing::Invoke;

namespace unitTests {

class cta_tape_daemon_RecallReportPackerTest : public ::testing::Test {
protected:
  void SetUp() {}

  void TearDown() {}

};  // class cta_tape_daemon_RecallReportPackerTest

class MockRetrieveJobExternalStats : public cta::MockRetrieveJob {
public:
  MockRetrieveJobExternalStats(cta::RetrieveMount& rm, int& completes, int& failures)
      : MockRetrieveJob(rm),
        completesRef(completes),
        failuresRef(failures) {}

  void asyncSetSuccessful() override { completesRef++; }

  void transferFailed(const std::string& failureReason, cta::log::LogContext&) override { failuresRef++; }

private:
  int& completesRef;
  int& failuresRef;
};

// Observe protocol selection without starting the report worker.
class MockCompletionReportPacker : public cta::tape::daemon::RecallReportPacker {
public:
  using RecallReportPacker::RecallReportPacker;
  MOCK_METHOD(void, reportEndOfSession, (cta::log::LogContext&), (override));
  MOCK_METHOD(void, reportEndOfSessionWithErrors, (const std::string&, cta::log::LogContext&), (override));
};

TEST_F(cta_tape_daemon_RecallReportPackerTest, SelectsCompletionProtocolFromOutcome) {
  using namespace cta::tape::daemon;
  cta::catalogue::DummyCatalogue catalogue;
  cta::MockRetrieveMount mount(catalogue);
  cta::log::StringLogger log("dummy", "completionPolicy", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  TapeSessionTracker tracker;
  MockCompletionReportPacker packer(&mount, lc, tracker);

  const auto check = [&](bool diagnostics) {
    EXPECT_CALL(packer, reportEndOfSession(testing::Ref(lc))).Times(diagnostics ? 0 : 1);
    EXPECT_CALL(packer, reportEndOfSessionWithErrors("End of recall session with error(s)", testing::Ref(lc)))
      .Times(diagnostics ? 1 : 0);
    packer.reportEndOfSessionFromOutcome(tracker.outcomeSnapshot(), lc);
    EXPECT_TRUE(testing::Mock::VerifyAndClearExpectations(&packer));
  };

  check(false);
  for (size_t i = 0; i < static_cast<size_t>(TapeSessionFailure::Count); ++i) {
    SCOPED_TRACE(i);
    tracker.beginTapeSession(cta::tape::session::SessionType::Retrieve);
    const auto failure = static_cast<TapeSessionFailure>(i);
    tracker.recordFailure(failure);
    const bool propagationOnly =
      failure == TapeSessionFailure::UnexpectedSession || failure == TapeSessionFailure::TaskInjection
      || failure == TapeSessionFailure::WorkerSignalling || failure == TapeSessionFailure::UnexpectedCleanup
      || failure == TapeSessionFailure::UnclassifiedFile;
    check(!propagationOnly);
  }

  for (size_t i = 0; i < static_cast<size_t>(TapeSessionEvent::Count); ++i) {
    SCOPED_TRACE(i);
    tracker.beginTapeSession(cta::tape::session::SessionType::Retrieve);
    tracker.recordEvent(static_cast<TapeSessionEvent>(i));
    EXPECT_FALSE(tracker.hasFailures());
    check(true);
  }

  tracker.beginTapeSession(cta::tape::session::SessionType::Retrieve);
  tracker.incrementTapeAlert(0x01);
  EXPECT_FALSE(tracker.hasFailures());
  check(true);

  tracker.beginTapeSession(cta::tape::session::SessionType::Retrieve);
  tracker.recordFailure(TapeSessionFailure::UnexpectedSession);
  tracker.recordFailure(TapeSessionFailure::DiskRead);
  check(true);
  tracker.beginTapeSession(cta::tape::session::SessionType::Retrieve);
  check(false);
}

TEST_F(cta_tape_daemon_RecallReportPackerTest, RecallReportPackerNominal) {
  auto catalogue = cta::catalogue::DummyCatalogue();
  cta::MockRetrieveMount retrieveMount(catalogue);

  ::testing::InSequence dummy;
  std::unique_ptr<cta::RetrieveJob> job1;
  int job1completes(0), job1failures(0);
  {
    std::unique_ptr<cta::MockRetrieveJob> mockJob(
      new MockRetrieveJobExternalStats(retrieveMount, job1completes, job1failures));
    job1.reset(mockJob.release());
  }
  int job2completes(0), job2failures(0);
  std::unique_ptr<cta::RetrieveJob> job2;
  {
    std::unique_ptr<cta::MockRetrieveJob> mockJob(
      new MockRetrieveJobExternalStats(retrieveMount, job2completes, job2failures));
    job2.reset(mockJob.release());
  }

  cta::log::StringLogger log("dummy", "cta_tape_RecallReportPackerNominal", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  cta::tape::daemon::TapeSessionTracker rrpTracker;
  cta::tape::daemon::RecallReportPacker rrp(&retrieveMount, lc, rrpTracker);
  rrp.startThreads();

  rrp.reportCompletedJob(std::move(job1), lc);
  rrp.reportCompletedJob(std::move(job2), lc);

  rrp.setTapeDone();
  rrp.setDiskDone();
  rrp.reportEndOfSession(lc);
  rrp.waitThread();

  std::string temp = log.getLog();
  ASSERT_NE(std::string::npos, temp.find("Nominal RecallReportPacker::EndofSession has been reported"));
  ASSERT_EQ(1, job1completes);
  ASSERT_EQ(1, job2completes);
  ASSERT_EQ(1, retrieveMount.completes);
}

TEST_F(cta_tape_daemon_RecallReportPackerTest, RecallReportPackerBadBadEnd) {
  auto catalogue = cta::catalogue::DummyCatalogue();
  cta::MockRetrieveMount retrieveMount(catalogue);

  ::testing::InSequence dummy;
  std::unique_ptr<cta::RetrieveJob> job1;
  int job1completes(0), job1failures(0);
  {
    std::unique_ptr<cta::MockRetrieveJob> mockJob(
      new MockRetrieveJobExternalStats(retrieveMount, job1completes, job1failures));
    job1.reset(mockJob.release());
  }
  int job2completes(0), job2failures(0);
  std::unique_ptr<cta::RetrieveJob> job2;
  {
    std::unique_ptr<cta::MockRetrieveJob> mockJob(
      new MockRetrieveJobExternalStats(retrieveMount, job2completes, job2failures));
    job2.reset(mockJob.release());
  }
  int job3completes(0), job3failures(0);
  std::unique_ptr<cta::RetrieveJob> job3;
  {
    std::unique_ptr<cta::MockRetrieveJob> mockJob(
      new MockRetrieveJobExternalStats(retrieveMount, job3completes, job3failures));
    job3.reset(mockJob.release());
  }

  cta::log::StringLogger log("dummy", "cta_tape_RecallReportPackerBadBadEnd", cta::log::DEBUG);
  cta::log::LogContext lc(log);

  cta::tape::daemon::TapeSessionTracker rrpTracker;
  cta::tape::daemon::RecallReportPacker rrp(&retrieveMount, lc, rrpTracker);
  rrp.startThreads();

  rrp.reportCompletedJob(std::move(job1), lc);
  rrp.reportCompletedJob(std::move(job2), lc);

  const std::string error_msg = "ERROR_TEST_MSG";
  const cta::exception::Exception ex(error_msg);
  rrpTracker.recordFailure(cta::tape::daemon::TapeSessionFailure::DiskRead);
  const auto failure = rrpTracker.recordFailure(cta::tape::daemon::TapeSessionFailure::UnclassifiedFile);
  rrp.reportFailedJob(std::move(job3), ex, lc, failure);

  rrp.setTapeDone();
  rrp.setDiskDone();
  rrp.reportEndOfSession(lc);
  rrp.waitThread();
  EXPECT_TRUE(rrpTracker.hasFailures());
  EXPECT_EQ(1,
            rrpTracker.outcomeSnapshot()
              .failures[static_cast<size_t>(cta::tape::daemon::TapeSessionFailure::UnclassifiedFile)]);
  EXPECT_EQ(
    1,
    rrpTracker.outcomeSnapshot().failures[static_cast<size_t>(cta::tape::daemon::TapeSessionFailure::DiskRead)]);

  const std::string temp = log.getLog();
  ASSERT_NE(std::string::npos, temp.find(error_msg));
  ASSERT_EQ(1, job1completes);
  ASSERT_EQ(1, job2completes);
#ifdef CTA_PGSCHED
  ASSERT_EQ(1u, retrieveMount.failedJobsReported);
  // The end-of-session-with-errors exit also releases the mount pins exactly once
  ASSERT_EQ(1u, retrieveMount.sameMountRequeueReleases);
#else
  ASSERT_EQ(1, job3failures);
#endif
  ASSERT_EQ(1, retrieveMount.completes);
}

TEST_F(cta_tape_daemon_RecallReportPackerTest, RejectsFailureFromAnotherTracker) {
  cta::catalogue::DummyCatalogue catalogue;
  cta::MockRetrieveMount mount(catalogue);
  cta::log::StringLogger log("dummy", "wrongTracker", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  cta::tape::daemon::TapeSessionTracker tracker;
  cta::tape::daemon::TapeSessionTracker other;
  cta::tape::daemon::RecallReportPacker reporter(&mount, lc, tracker);
  const auto failure = other.recordFailure(cta::tape::daemon::TapeSessionFailure::DiskWrite);
  EXPECT_THROW(reporter.reportFailedJob(nullptr, cta::exception::Exception("failed"), lc, failure), std::logic_error);
  EXPECT_FALSE(tracker.hasFailures());
}

#ifdef CTA_PGSCHED

class MockRetrieveJobWithPrepare : public cta::MockRetrieveJob {
public:
  int prepareCount = 0;

  explicit MockRetrieveJobWithPrepare(cta::RetrieveMount& rm) : cta::MockRetrieveJob(rm) {}

  void prepareFailTransfer(const std::string&) override { prepareCount++; }
};

class MockRetrieveMountWithBatch : public cta::MockRetrieveMount {
public:
  int flushCount = 0;
  size_t lastBatchSize = 0;
  int successCount = 0;
  int failureCount = 0;
  int flushesBeforeRelease = -1;

  explicit MockRetrieveMountWithBatch(cta::catalogue::Catalogue& catalogue) : cta::MockRetrieveMount(catalogue) {}

  void setJobBatchTransferred(std::queue<std::unique_ptr<cta::RetrieveJob>>& successfulRetrieveJobs,
                              cta::log::LogContext&) override {
    while (!successfulRetrieveJobs.empty()) {
      successCount++;
      successfulRetrieveJobs.pop();
    }
  }

  void failTransferBatch(std::vector<std::unique_ptr<cta::RetrieveJob>>& jobs, cta::log::LogContext&) override {
    flushCount++;
    lastBatchSize = jobs.size();
    failureCount += static_cast<int>(jobs.size());
  }

  void releaseSameMountRequeues(cta::log::LogContext& lc) override {
    cta::MockRetrieveMount::releaseSameMountRequeues(lc);
    flushesBeforeRelease = flushCount;
  }
};

TEST_F(cta_tape_daemon_RecallReportPackerTest, RecallReportPackerPgschedAccumulateSmallBatch) {
  auto catalogue = cta::catalogue::DummyCatalogue();
  MockRetrieveMountWithBatch retrieveMount(catalogue);

  cta::log::StringLogger log("dummy", "RecallReportPackerPgschedAccumulateSmallBatch", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  cta::tape::daemon::TapeSessionTracker rrpTracker;
  cta::tape::daemon::RecallReportPacker rrp(&retrieveMount, lc, rrpTracker);
  rrp.startThreads();

  // 3 failed jobs — well below c_failedJobsBatchMax, so no mid-session flush
  for (int i = 0; i < 3; i++) {
    std::unique_ptr<cta::RetrieveJob> job(new MockRetrieveJobWithPrepare(retrieveMount));
    const cta::exception::Exception ex("failure " + std::to_string(i));
    const auto failure = rrpTracker.recordFailure(cta::tape::daemon::TapeSessionFailure::UnclassifiedFile);
    rrp.reportFailedJob(std::move(job), ex, lc, failure);
  }

  rrp.setTapeDone();
  rrp.setDiskDone();
  rrp.reportEndOfSession(lc);
  rrp.waitThread();

  // End-of-session triggers exactly one failTransferBatch call with all 3 jobs
  ASSERT_EQ(1, retrieveMount.flushCount);
  ASSERT_EQ(3, retrieveMount.failureCount);
  ASSERT_EQ(0, retrieveMount.successCount);
  ASSERT_EQ(1, retrieveMount.completes);
  // The worker's exit path must release the mount pins of requeued retries exactly once,
  // and only after the final flush: releasing first would leave the last batch pinned
  ASSERT_EQ(1, retrieveMount.sameMountRequeueReleases);
  ASSERT_EQ(1, retrieveMount.flushesBeforeRelease);
}

TEST_F(cta_tape_daemon_RecallReportPackerTest, RecallReportPackerPgschedBatchSizeFlush) {
  auto catalogue = cta::catalogue::DummyCatalogue();
  MockRetrieveMountWithBatch retrieveMount(catalogue);

  cta::log::StringLogger log("dummy", "RecallReportPackerPgschedBatchSizeFlush", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  cta::tape::daemon::TapeSessionTracker rrpTracker;
  cta::tape::daemon::RecallReportPacker rrp(&retrieveMount, lc, rrpTracker);
  rrp.startThreads();

  // Send 601 failed jobs: the 600th triggers an immediate mid-session flush,
  // leaving 1 job accumulated for the end-of-session flush.
  // 600 matches c_failedJobsBatchMax in RecallReportPacker.
  for (int i = 0; i < 601; i++) {
    std::unique_ptr<cta::RetrieveJob> job(new MockRetrieveJobWithPrepare(retrieveMount));
    const cta::exception::Exception ex("failure " + std::to_string(i));
    const auto failure = rrpTracker.recordFailure(cta::tape::daemon::TapeSessionFailure::UnclassifiedFile);
    rrp.reportFailedJob(std::move(job), ex, lc, failure);
  }

  rrp.setTapeDone();
  rrp.setDiskDone();
  rrp.reportEndOfSession(lc);
  rrp.waitThread();

  // Two flushes: one mid-session at batch size 600, one at end-of-session with remaining 1
  ASSERT_EQ(2, retrieveMount.flushCount);
  ASSERT_EQ(601, retrieveMount.failureCount);
  ASSERT_EQ(0, retrieveMount.successCount);
  ASSERT_EQ(1, retrieveMount.completes);
}

TEST_F(cta_tape_daemon_RecallReportPackerTest, RecallReportPackerPgschedFailuresPiggybackOnSuccessFlush) {
  auto catalogue = cta::catalogue::DummyCatalogue();
  MockRetrieveMountWithBatch retrieveMount(catalogue);

  cta::log::StringLogger log("dummy", "RecallReportPackerPgschedFailuresPiggybackOnSuccessFlush", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  cta::tape::daemon::TapeSessionTracker rrpTracker;
  cta::tape::daemon::RecallReportPacker rrp(&retrieveMount, lc, rrpTracker);
  rrp.startThreads();

  // 3 failures — below c_failedJobsBatchMax (600), so no batch-size flush mid-session
  for (int i = 0; i < 3; i++) {
    std::unique_ptr<cta::RetrieveJob> job(new MockRetrieveJobWithPrepare(retrieveMount));
    const cta::exception::Exception ex("failure " + std::to_string(i));
    const auto failure = rrpTracker.recordFailure(cta::tape::daemon::TapeSessionFailure::UnclassifiedFile);
    rrp.reportFailedJob(std::move(job), ex, lc, failure);
  }

  // RECALL_REPORT_PACKER_FLUSH_SIZE (2000) successful jobs trigger fullCheckAndFinishAsyncExecute(),
  // which also calls flushFailedJobs() so a failed-job batch below c_failedJobsBatchMax still goes
  // out on the same periodic/count-driven flush event as the successful batch.
  // MockRetrieveJob::asyncSetSuccessful() does not throw, so all 2000 reach m_successfulRetrieveJobs.
  for (unsigned int i = 0; i < 2000; i++) {
    std::unique_ptr<cta::RetrieveJob> job(new MockRetrieveJobWithPrepare(retrieveMount));
    rrp.reportCompletedJob(std::move(job), lc);
  }

  rrp.setTapeDone();
  rrp.setDiskDone();
  rrp.reportEndOfSession(lc);
  rrp.waitThread();

  // Failures are flushed mid-session by the success-batch piggyback (once 2000 successes
  // accumulate, fullCheckAndFinishAsyncExecute flushes both); end-of-session finds both
  // accumulators empty and produces no additional calls.
  ASSERT_EQ(1, retrieveMount.flushCount);
  ASSERT_EQ(3, retrieveMount.failureCount);
  ASSERT_EQ(2000, retrieveMount.successCount);
  ASSERT_EQ(1, retrieveMount.completes);
}

// --- Real (unmocked) RetrieveMount batch-wrapper coverage ---
//
// All the pgsched tests above exercise RecallReportPacker's accumulation logic through
// MockRetrieveMountWithBatch, which overrides cta::RetrieveMount::failTransferBatch() directly -
// so the real unwrap-and-delegate body of that method (scheduler/RetrieveMount.cpp) never
// actually runs under test. The test below constructs a real cta::RetrieveMount wrapping a
// minimal fake SchedulerDatabase::RetrieveMount to close that gap.

// Minimal SchedulerDatabase::RetrieveJob fake: records prepareFailTransfer() calls, nothing else.
class FakeSchedDbRetrieveJob : public cta::SchedulerDatabase::RetrieveJob {
public:
  int prepareFailTransferCalls = 0;
  std::string lastFailureReason;

  void asyncSetSuccessful() override {}

  void failTransfer(const std::string&, cta::log::LogContext&) override {
    throw cta::exception::Exception("FakeSchedDbRetrieveJob::failTransfer() should not be called by this test");
  }

  void failReport(const std::string&, cta::log::LogContext&) override {
    throw cta::exception::Exception("FakeSchedDbRetrieveJob::failReport() should not be called by this test");
  }

  void prepareFailTransfer(const std::string& failureReason) override {
    prepareFailTransferCalls++;
    lastFailureReason = failureReason;
  }

  void prepareFailReport(const std::string&) override {}

  void abort(const std::string&, cta::log::LogContext&) override {}

  void initialize(const cta::rdbms::Rset&, bool) override {}

  bool releaseToPool() override { return false; }

  void fail() override {}
};

// Minimal SchedulerDatabase::RetrieveMount fake: records exactly what failTransferBatch()
// receives - call count and the raw pointers themselves, in order.
class FakeSchedDbRetrieveMount : public cta::SchedulerDatabase::RetrieveMount {
public:
  std::vector<cta::SchedulerDatabase::RetrieveJob*> lastFailTransferBatch;
  int failTransferBatchCalls = 0;
  int releaseSameMountRequeuesCalls = 0;

  const MountInfo& getMountInfo() override { return mountInfo; }

  std::list<std::unique_ptr<cta::SchedulerDatabase::RetrieveJob>>
  getNextJobBatch(uint64_t, uint64_t, cta::log::LogContext&) override {
    return {};
  }

  void requeueJobBatch(std::list<std::unique_ptr<cta::SchedulerDatabase::RetrieveJob>>&,
                       cta::log::LogContext&) override {}

  uint64_t requeueJobBatch(const std::list<std::string>&, cta::log::LogContext&) const override { return 0; }

  void reportTapeSessionState(cta::common::dataStructures::TapeSessionState, time_t) override {}

  void setTapeSessionStats(const cta::tape::daemon::TapeTransferStats&) override {}

  void flushAsyncSuccessReports(std::list<cta::SchedulerDatabase::RetrieveJob*>&, cta::log::LogContext&) override {}

  void setJobBatchTransferred(std::list<std::unique_ptr<cta::SchedulerDatabase::RetrieveJob>>&,
                              cta::log::LogContext&) override {}

  void addDiskSystemToSkip(const DiskSystemToSkip&) override {}

  void putQueueToSleep(const std::string&, const uint64_t, cta::log::LogContext&) override {}

  void failTransferBatch(std::vector<cta::SchedulerDatabase::RetrieveJob*>& batch, cta::log::LogContext&) override {
    failTransferBatchCalls++;
    lastFailTransferBatch = batch;
  }

  void releaseSameMountRequeues(cta::log::LogContext&) override { releaseSameMountRequeuesCalls++; }
};

// Exposes cta::RetrieveMount's protected (catalogue, dbMount) constructor so the test can wrap a
// FakeSchedDbRetrieveMount without overriding the method under test - unlike
// MockRetrieveMount/MockRetrieveMountWithBatch, which both override failTransferBatch() directly.
class RetrieveMountWithRealDbDelegate : public cta::RetrieveMount {
public:
  RetrieveMountWithRealDbDelegate(cta::catalogue::Catalogue& catalogue,
                                  std::unique_ptr<cta::SchedulerDatabase::RetrieveMount> dbMount)
      : cta::RetrieveMount(catalogue, std::move(dbMount)) {}
};

TEST_F(cta_tape_daemon_RecallReportPackerTest, RetrieveMountFailTransferBatchVectorOverloadDelegatesToDbMount) {
  auto catalogue = cta::catalogue::DummyCatalogue();
  auto dbMountUP = std::make_unique<FakeSchedDbRetrieveMount>();
  auto* dbMount = dbMountUP.get();
  RetrieveMountWithRealDbDelegate mount(catalogue, std::move(dbMountUP));

  std::vector<std::unique_ptr<cta::RetrieveJob>> failedJobs;
  std::vector<cta::SchedulerDatabase::RetrieveJob*> expectedDbJobPtrs;
  for (int i = 0; i < 3; i++) {
    auto dbJob = std::make_unique<FakeSchedDbRetrieveJob>();
    expectedDbJobPtrs.push_back(dbJob.get());
    failedJobs.push_back(std::make_unique<cta::RetrieveJob>(&mount, std::move(dbJob)));
  }

  cta::log::StringLogger log("dummy", "RetrieveMountFailTransferBatchVectorOverload", cta::log::DEBUG);
  cta::log::LogContext lc(log);
  mount.failTransferBatch(failedJobs, lc);

  // Real body: unwraps each cta::RetrieveJob to its underlying m_dbJob raw pointer and forwards
  // the resulting vector, unchanged, to the DB mount - verified here end to end.
  ASSERT_EQ(1, dbMount->failTransferBatchCalls);
  ASSERT_EQ(expectedDbJobPtrs, dbMount->lastFailTransferBatch);
}

#endif  // CTA_PGSCHED

}  // namespace unitTests
