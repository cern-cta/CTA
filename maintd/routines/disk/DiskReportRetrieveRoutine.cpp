/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "DiskReportRetrieveRoutine.hpp"

#include "common/log/TimingList.hpp"
#include "scheduler/ArchiveJob.hpp"
#include "scheduler/RetrieveJob.hpp"
#include "scheduler/Scheduler.hpp"

#include <chrono>
#include <thread>

namespace cta::maintd {

DiskReportRetrieveRoutine::DiskReportRetrieveRoutine(cta::log::LogContext& lc,
                                                     cta::Scheduler& scheduler,
                                                     int batchSize,
                                                     int softTimeout,
                                                     int iterSleepMs)
    : m_lc(lc),
      m_scheduler(scheduler),
      m_batchSize(batchSize),
      m_softTimeout(softTimeout),
      m_iterSleepMs(iterSleepMs) {
  log::ScopedParamContainer params(m_lc);
  params.add("softTimeout", softTimeout);
  params.add("batchSize", batchSize);
  params.add("iterSleepMs", iterSleepMs);
  m_lc.log(cta::log::INFO, "In DiskReportRetrieveRoutine: Created DiskReportRetrieveRoutine");
}

uint64_t DiskReportRetrieveRoutine::reportOneBatch() {
  log::TimingList timings;
  m_lc.log(cta::log::DEBUG,
           "In DiskReportRetrieveRoutine::reportOneBatch(): getting next retrieve jobs to report from Scheduler DB");
  utils::Timer t1;
  auto retrieveJobsToReport = m_scheduler.getNextRetrieveJobsToReportBatch(m_batchSize, m_lc);

  if (retrieveJobsToReport.empty()) {
    // We are done for now
    return 0;
  }

  const uint64_t reported = retrieveJobsToReport.size();
  timings.insertAndReset("getRetrieveJobsToReportTime", t1);
  log::ScopedParamContainer params(m_lc);
  params.add("retrieveJobsReported", reported);
  utils::Timer t2;
  m_scheduler.reportRetrieveJobsBatch(retrieveJobsToReport, m_reporterFactory, timings, t1, m_lc);
  timings.insertAndReset("reportRetrieveJobsTime", t2);
  timings.addToLog(params);
  m_lc.log(cta::log::DEBUG, "In DiskReportRetrieveRoutine::reportOneBatch(): did one round of retrieve reports.");
  return reported;
}

void DiskReportRetrieveRoutine::execute() {
  utils::Timer totalTime;
  uint64_t numberOfBatchReported = 0;

  while (totalTime.secs() < m_softTimeout) {
    const uint64_t reported = reportOneBatch();
    if (reported == 0) {
      // We are done for now
      break;
    }
    numberOfBatchReported += reported;
    if (m_iterSleepMs > 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(m_iterSleepMs));
    }
  }

  if (numberOfBatchReported > 0) {
    log::ScopedParamContainer params(m_lc);
    params.add("batchesReported", numberOfBatchReported);
    params.add("duration", totalTime.secs());
    m_lc.log(log::INFO, "In DiskReportRetrieveRoutine::execute(): finished one pass.");
  }
}

#ifdef CTA_PGSCHED
RoutineOutcome DiskReportRetrieveRoutine::runBatch([[maybe_unused]] uint64_t roundSeq) {
  const uint64_t reported = reportOneBatch();
  RoutineOutcome outcome;
  outcome.madeProgress = reported > 0;
  // A full batch may hide a backlog; the runner's drain loop then gives this routine another round.
  outcome.backlogLikely = reported == static_cast<uint64_t>(m_batchSize);
  return outcome;
}
#endif

std::string DiskReportRetrieveRoutine::getName() const {
  return "DiskReportRetrieveRoutine";
}

}  // namespace cta::maintd
