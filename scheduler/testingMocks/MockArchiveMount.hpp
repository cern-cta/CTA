/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "scheduler/ArchiveMount.hpp"
#include "scheduler/testingMocks/MockArchiveJob.hpp"

namespace cta {

class MockArchiveMount : public cta::ArchiveMount {
public:
  int getJobs;
  int completes;

  explicit MockArchiveMount(cta::catalogue::Catalogue& catalogue)
      : cta::ArchiveMount(catalogue),
        getJobs(0),
        completes(0) {}

  ~MockArchiveMount() noexcept override = default;

  std::unique_ptr<cta::ArchiveJob> getNextJob() {
    getJobs++;
    if (m_jobs.empty()) {
      return {};
    } else {
      std::unique_ptr<cta::ArchiveJob> job = std::move(m_jobs.front());
      m_jobs.pop_front();
      return job;
    }
  }

  void
  reportJobsBatchTransferred(std::queue<std::unique_ptr<cta::ArchiveJob>>& successfulArchiveJobs,
                             std::queue<cta::catalogue::TapeItemWritten>& skippedFiles,
                             std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>>& failedToReportArchiveJobs,
                             cta::log::LogContext& logContext) override {
    bool catalogue_updated = false;
    try {
      std::set<cta::catalogue::TapeItemWrittenPointer> tapeItemsWritten;
      std::list<std::unique_ptr<cta::ArchiveJob>> validatedSuccessfulArchiveJobs;
      while (!successfulArchiveJobs.empty()) {
        // Get the next job to report and make sure we will not attempt to process it twice.
        std::unique_ptr<cta::ArchiveJob> job = std::move(successfulArchiveJobs.front());
        successfulArchiveJobs.pop();
        if (!job) {
          continue;
        }
        tapeItemsWritten.emplace(job->validateAndGetTapeFileWritten());
        validatedSuccessfulArchiveJobs.emplace_back(std::move(job));
        job.reset(nullptr);
      }
      while (!skippedFiles.empty()) {
        auto tiwup = std::make_unique<cta::catalogue::TapeItemWritten>();
        *tiwup = skippedFiles.front();
        skippedFiles.pop();
        tapeItemsWritten.emplace(tiwup.release());
      }
      m_catalogue.TapeFile()->filesWrittenToTape(tapeItemsWritten);
      catalogue_updated = true;
      for (auto& job : validatedSuccessfulArchiveJobs) {
        auto* maj = dynamic_cast<MockArchiveJob*>(job.get());
        if (!maj) {
          throw cta::exception::Exception("Wrong job type.");
        }
        maj->reportJobSucceeded();
        logContext.log(log::INFO, "Reported to the client a full file archival.");
      }
      logContext.log(log::INFO, "Reported to the client that a batch of files was written on tape");
    } catch (const cta::exception::Exception& e) {
      cta::log::ScopedParamContainer params(logContext);
      params.add(semconv::log::exceptionMessage, e.getMessageValue());
      const std::string msg_error = "In ArchiveMount::reportJobsBatchWritten(): got an exception";
      logContext.log(cta::log::ERROR, msg_error);
      if (catalogue_updated) {
        throw cta::ArchiveMount::FailedReportMoveToQueue(msg_error);
      } else {
        throw cta::ArchiveMount::FailedReportCatalogueUpdate(msg_error);
      }
    }
  }

  void complete() override { completes++; }

#ifdef CTA_PGSCHED
  void failTransferBatch(std::vector<std::unique_ptr<cta::ArchiveJob>>& /*failedJobs*/,
                         cta::log::LogContext& /*lc*/) override {}

  // There is no database mount here. Count the release at the end of the session.
  void releaseSameMountRequeues(cta::log::LogContext&) override { sameMountRequeueReleases++; }

  size_t sameMountRequeueReleases = 0;
#endif

private:
  std::list<std::unique_ptr<cta::ArchiveJob>> m_jobs;

public:
  void createArchiveJobs(const unsigned int nbJobs) {
    for (unsigned int i = 0; i < nbJobs; i++) {
      m_jobs.push_back(
        std::unique_ptr<cta::ArchiveJob>(new cta::MockArchiveJob(this, ::cta::ArchiveMount::m_catalogue)));
    }
  }
};  // class MockArchiveMount
}  // namespace cta
