/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "RoutineRunner.hpp"

#include "common/exception/Errnum.hpp"
#include "common/exception/UserError.hpp"
#include "common/semconv/Attributes.hpp"
#include "common/utils/InterruptibleSleep.hpp"
#include "common/utils/Timer.hpp"
#include "rdbms/Login.hpp"
#include "telemetry/metrics/MaintdMetrics.hpp"

#include <chrono>
#include <opentelemetry/context/runtime_context.h>
#include <signal.h>
#include <string>
#include <sys/prctl.h>

namespace cta::maintd {

namespace {

// Don't say this out loud
int64_t nowSecs() {
  return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

void logProgramStopping(cta::log::LogContext& lc) {
  lc.logger()(cta::log::INFO,
              std::string("Stopping ") + cta::semconv::attr::ServiceNameValues::kCtaMaintd,
              {
                {cta::semconv::log::eventName, cta::semconv::log::EventNameValues::kProgramStopping}
  });
}

}  // namespace

RoutineRunner::RoutineRunner(const RoutinesConfig& routinesConfig, std::vector<std::unique_ptr<IRoutine>> routines)
    : m_config(routinesConfig),
      m_routines(std::move(routines)) {}

//------------------------------------------------------------------------------
// RoutineRunner::stop
//------------------------------------------------------------------------------
void RoutineRunner::stop() {
  m_running = false;
  // Also wakes an in-progress inter-cycle sleep, so shutdown does not wait out the interval.
  m_stopSource.request_stop();
}

RunOutcome RoutineRunner::safeRunRoutine(IRoutine& routine, uint64_t cycleSeq, cta::log::LogContext& lc) const {
  log::ScopedParamContainer params(lc);
  params.add("routine", routine.getName()).add("cycle", cycleSeq);
  // The instruments are only instantiated once telemetry is configured; skip them otherwise.
  auto recordBatch = [&routine](const char* outcomeValue) {
    if (cta::telemetry::metrics::ctaMaintdRoutineRunCount) {
      cta::telemetry::metrics::ctaMaintdRoutineRunCount->Add(1,
                                                             {
                                                               {cta::semconv::attr::kCtaRoutineName, routine.getName()},
                                                               {cta::semconv::attr::kCtaRunOutcome,  outcomeValue     }
      });
    }
  };
  try {
    lc.log(log::INFO, "In RoutineRunner::safeRunRoutine(): Routine started");
    cta::utils::Timer t;
    RunOutcome outcome = routine.runBatch(cycleSeq);
    lc.log(log::INFO, "In RoutineRunner::safeRunRoutine(): Routine finished");
    if (cta::telemetry::metrics::ctaMaintdRoutineDuration) {
      cta::telemetry::metrics::ctaMaintdRoutineDuration->Record(
        t.msecs(),
        {
          {cta::semconv::attr::kCtaRoutineName, routine.getName()}
      },
        opentelemetry::context::RuntimeContext::GetCurrent());
    }
    // A deferral outranks progress, so "progress" counts clean productive batches only and a
    // deferral is never hidden behind one. A batch is one transaction over one unit of work, so in
    // practice a deferral comes with nothing committed; the ordering is what keeps that true if a
    // future batch ever reports both.
    recordBatch(outcome.deferred       ? cta::semconv::attr::CtaRunOutcomeValues::kDeferred :
                outcome.madeProgress() ? cta::semconv::attr::CtaRunOutcomeValues::kProgress :
                                         cta::semconv::attr::CtaRunOutcomeValues::kIdle);
    return outcome;
  } catch (cta::exception::Exception& ex) {
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(log::ERR, "In RoutineRunner::safeRunRoutine(): received an exception. Backtrace follows.");
    lc.logBacktrace(log::INFO, ex.backtrace());
  } catch (std::exception& ex) {
    params.add(semconv::log::exceptionMessage, ex.what());
    lc.log(log::ERR, "In RoutineRunner::safeRunRoutine(): received a std::exception.");
  } catch (...) {
    lc.log(log::ERR, "In RoutineRunner::safeRunRoutine(): received an unknown exception.");
  }
  recordBatch(cta::semconv::attr::CtaRunOutcomeValues::kException);
  // An exception already means no committed progress and no reason to hurry the next cycle.
  return {};
}

//------------------------------------------------------------------------------
// RoutineRunner::run
//------------------------------------------------------------------------------
void RoutineRunner::run(cta::log::LogContext& lc) {
  // At least one routine should be enabled.
  if (m_routines.empty()) {
    throw exception::UserError("No routines enabled.");
  }
  const std::stop_token stopToken = m_stopSource.get_token();
  // A stop() between construction and here must not be overwritten by m_running = true, or a whole
  // cycle runs after shutdown was already asked for.
  if (stopToken.stop_requested()) {
    logProgramStopping(lc);
    return;
  }
  m_running = true;
  lc.logger()(cta::log::INFO,
              std::string("Started ") + cta::semconv::attr::ServiceNameValues::kCtaMaintd,
              {
                {cta::semconv::log::eventName, cta::semconv::log::EventNameValues::kProgramStarted}
  });
  // Number of the current cycle: starts at 1 and only ever grows for the lifetime of this run.
  // Each routine receives it in runBatch(). A routine that computes something once per cycle and
  // shares it with its sibling routines (for example one dead-mount discovery query serving all
  // the cleanup routines of a cycle) uses this number to tell "computed in this cycle, reuse it"
  // from "left over from an earlier cycle, recompute it". The value 0 never appears here: it is
  // what a routine sees when it is executed directly, outside the runner.
  uint64_t cycleSeq = 0;
  while (!stopToken.stop_requested()) {
    ++cycleSeq;
    m_executionStartTime = nowSecs();
    lc.log(log::DEBUG, "In RoutineRunner::run(): Executing all routines.");
    // One batch per routine per cycle. A routine whose batch committed progress on a full page
    // (RunOutcome::shouldDrainAgain()) has backlog: the runner then skips the inter-cycle sleep, so a
    // backlog is worked off at back-to-back cycles instead of batch_size rows per sleep interval.
    // Every cycle still runs every routine exactly once, in declaration order, and stays bounded by
    // the number of routines, so the liveness ceiling (max_cycle_duration_secs) keeps its plain
    // per-cycle meaning. A routine that never reports backlog (the default runBatch(), which covers
    // every objectstore routine) can never shorten the sleep.
    bool backlogRemains = false;
    uint64_t committedTotal = 0;
    for (const auto& routine : m_routines) {
      const RunOutcome outcome = safeRunRoutine(*routine, cycleSeq, lc);
      if (stopToken.stop_requested()) {
        m_running = false;
        logProgramStopping(lc);
        return;
      }
      backlogRemains = backlogRemains || outcome.shouldDrainAgain();
      committedTotal += outcome.committed;
    }
    m_sleepStartTime = nowSecs();
    if (backlogRemains) {
      log::ScopedParamContainer(lc)
        .add("cycle", cycleSeq)
        .add("committedRows", committedTotal)
        .log(log::INFO, "In RoutineRunner::run(): backlog remains; starting the next cycle without sleeping.");
      if (cta::telemetry::metrics::ctaMaintdCycleBacklogCount) {
        cta::telemetry::metrics::ctaMaintdCycleBacklogCount->Add(1);
      }
      continue;
    }
    cta::utils::interruptibleSleep(stopToken, std::chrono::seconds(m_config.cycle_sleep_interval_secs));
  }
  m_running = false;
  logProgramStopping(lc);
}

/**
 * The routine runner is considered ready when:
 * - the routine runner is running
 * - the catalogue is reachable (not implemented yet)
 * - the scheduler is reachable (not implemented yet)
 */
bool RoutineRunner::isReady() const {
  return m_running;
}

/**
 * The routine runner is considered alive when either :
 * - it is currently sleeping and it has not exceeded the sleep interval (by too much).
 * - it is currently executing a routine cycle and it has not exceeded the maximum cycle duration.
 */
bool RoutineRunner::isLive() const {
  if (!m_running) {
    // We consider ourselves alive if we haven't started yet, because a restart likely won't fix this.
    return true;
  }
  // If the executionStartTime is the most recent, it means we are currently executing.
  if (m_executionStartTime > m_sleepStartTime) {
    // Check that we have not been executing for too long
    return (nowSecs() - m_executionStartTime) < m_config.max_cycle_duration_secs;
  }
  // The sleepStartTime is the most recent, so we are currently sleeping.
  // Check that we have not been sleeping for too long.
  // We need to give it a few extra seconds as the transition from sleeping to executing is not instant
  return (nowSecs() - m_sleepStartTime) < m_config.cycle_sleep_interval_secs + 5;
}

}  // namespace cta::maintd
