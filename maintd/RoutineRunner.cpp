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

IRoutine::Outcome RoutineRunner::safeRunRoutine(IRoutine& routine, uint64_t cycleSeq, cta::log::LogContext& lc) const {
  log::ScopedParamContainer params(lc);
  params.add("routine", routine.getName()).add("cycle", cycleSeq);
  // The instruments are only instantiated once telemetry is configured; skip them otherwise.
  auto recordRun = [&routine](const char* outcomeValue) {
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
    const IRoutine::Outcome outcome = routine.execute();
    lc.log(log::INFO, "In RoutineRunner::safeRunRoutine(): Routine finished");
    if (cta::telemetry::metrics::ctaMaintdRoutineDuration) {
      cta::telemetry::metrics::ctaMaintdRoutineDuration->Record(
        t.msecs(),
        {
          {cta::semconv::attr::kCtaRoutineName, routine.getName()}
      },
        opentelemetry::context::RuntimeContext::GetCurrent());
    }
    recordRun(outcome == IRoutine::Outcome::kIdle     ? cta::semconv::attr::CtaRunOutcomeValues::kIdle :
              outcome == IRoutine::Outcome::kMoreWork ? cta::semconv::attr::CtaRunOutcomeValues::kMoreWork :
                                                        cta::semconv::attr::CtaRunOutcomeValues::kDone);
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
  recordRun(cta::semconv::attr::CtaRunOutcomeValues::kException);
  // An exception means no reason to hurry the next cycle.
  return IRoutine::Outcome::kDone;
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
  // Number of the current cycle, for the logs: starts at 1 and only ever grows for the lifetime
  // of this run.
  uint64_t cycleSeq = 0;
  while (!stopToken.stop_requested()) {
    ++cycleSeq;
    m_executionStartTime = nowSecs();
    lc.log(log::DEBUG, "In RoutineRunner::run(): Executing all routines.");
    // One execution per routine per cycle. A routine reporting kMoreWork has backlog: the runner
    // then skips the inter-cycle sleep, so the backlog is worked off at back-to-back cycles.
    // Every cycle still runs every routine exactly once, in declaration order, and stays bounded,
    // so the liveness ceiling (max_cycle_duration_secs) keeps its plain per-cycle meaning.
    bool backlogRemains = false;
    for (const auto& routine : m_routines) {
      const IRoutine::Outcome outcome = safeRunRoutine(*routine, cycleSeq, lc);
      if (stopToken.stop_requested()) {
        m_running = false;
        logProgramStopping(lc);
        return;
      }
      backlogRemains = backlogRemains || outcome == IRoutine::Outcome::kMoreWork;
    }
    m_sleepStartTime = nowSecs();
    if (backlogRemains) {
      log::ScopedParamContainer(lc)
        .add("cycle", cycleSeq)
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
