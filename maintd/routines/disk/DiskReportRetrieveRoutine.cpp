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

IRoutine::Outcome DiskReportRetrieveRoutine::execute() {
  utils::Timer totalTime;
  uint64_t numberOfBatchReported = 0;

  while (totalTime.secs() < m_softTimeout) {
    log::TimingList timings;
    m_lc.log(cta::log::DEBUG,
             "In DiskReportRetrieveRoutine::execute(): getting next retrieve jobs to report from Scheduler DB");
    utils::Timer t1;
    auto retrieveJobsToReport = m_scheduler.getNextRetrieveJobsToReportBatch(m_batchSize, m_lc);

    if (retrieveJobsToReport.empty()) {
      // We are done for now
      break;
    }

    timings.insertAndReset("getRetrieveJobsToReportTime", t1);
    log::ScopedParamContainer params(m_lc);
    params.add("retrieveJobsReported", retrieveJobsToReport.size());
    utils::Timer t2;
    m_scheduler.reportRetrieveJobsBatch(retrieveJobsToReport, m_reporterFactory, timings, t1, m_lc);
    numberOfBatchReported += retrieveJobsToReport.size();
    timings.insertAndReset("reportRetrieveJobsTime", t2);
    timings.addToLog(params);
    m_lc.log(cta::log::DEBUG, "In DiskReportRetrieveRoutine::execute(): did one round of retrieve reports.");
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
  return Outcome::kDone;
}

std::string DiskReportRetrieveRoutine::getName() const {
  return "DiskReportRetrieveRoutine";
}

}  // namespace cta::maintd
