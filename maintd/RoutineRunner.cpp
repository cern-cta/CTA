/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "RoutineRunner.hpp"

#include "common/exception/Errnum.hpp"
#include "common/exception/UserError.hpp"
#include "common/semconv/Attributes.hpp"
#include "common/utils/Timer.hpp"
#include "rdbms/Login.hpp"
#include "telemetry/metrics/MaintdMetrics.hpp"

#include <chrono>
#include <opentelemetry/context/runtime_context.h>
#include <signal.h>
#include <string>
#include <sys/prctl.h>

namespace cta::maintd {

// Don't say this out loud
int64_t nowSecs() {
  return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

RoutineRunner::RoutineRunner(const RoutinesConfig& routinesConfig, std::vector<std::unique_ptr<IRoutine>> routines)
    : m_config(routinesConfig),
      m_routines(std::move(routines)) {}

//------------------------------------------------------------------------------
// RoutineRunner::stop
//------------------------------------------------------------------------------
void RoutineRunner::stop() {
  m_running = false;
  // Wake an inter-cycle sleep so shutdown does not wait out the interval. The flag is set before
  // the notify and re-read under the lock by the sleeper, so a stop racing the start of a sleep
  // cannot be missed.
  { std::lock_guard<std::mutex> lock(m_sleepMutex); }
  m_sleepCondition.notify_all();
}

void RoutineRunner::sleepBetweenCycles() {
  std::unique_lock<std::mutex> lock(m_sleepMutex);
  m_sleepCondition.wait_for(lock, std::chrono::seconds(m_config.cycle_sleep_interval_secs), [this] {
    return !m_running;
  });
}

BatchOutcome RoutineRunner::safeRunRoutine(IRoutine& routine, uint64_t roundSeq, cta::log::LogContext& lc) const {
  log::ScopedParamContainer params(lc);
  params.add("routine", routine.getName()).add("round", roundSeq);
  // The instruments are only instantiated once telemetry is configured; skip them otherwise.
  auto recordBatch = [&routine](const char* outcomeValue) {
    if (cta::telemetry::metrics::ctaMaintdRoutineBatchCount) {
      cta::telemetry::metrics::ctaMaintdRoutineBatchCount->Add(
        1,
        {
          {cta::semconv::attr::kCtaRoutineName,  routine.getName()},
          {cta::semconv::attr::kCtaBatchOutcome, outcomeValue     }
      });
    }
  };
  try {
    lc.log(log::INFO, "In RoutineRunner::safeRunRoutine(): Routine started");
    cta::utils::Timer t;
    BatchOutcome outcome = routine.runBatch(roundSeq);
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
    recordBatch(outcome.deferred       ? cta::semconv::attr::CtaBatchOutcomeValues::kDeferred :
                outcome.madeProgress() ? cta::semconv::attr::CtaBatchOutcomeValues::kProgress :
                                         cta::semconv::attr::CtaBatchOutcomeValues::kIdle);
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
  recordBatch(cta::semconv::attr::CtaBatchOutcomeValues::kException);
  // An exception already means no committed progress and no reason to drain again this cycle.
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
  m_running = true;
  lc.logger()(cta::log::INFO,
              std::string("Started ") + cta::semconv::attr::ServiceNameValues::kCtaMaintd,
              {
                {cta::semconv::log::eventName, cta::semconv::log::EventNameValues::kProgramStarted}
  });
  // Budget for STARTING batches, kept under isLive()'s ceiling: once an execution runs longer than
  // max_cycle_duration_secs the health endpoint reports the process unhealthy and a configured
  // probe may restart it. The remainder of the ceiling is the reserve for the one batch still
  // running when the budget expires; the inter-cycle sleep has its own liveness window, so it
  // needs no reserve here. A blocked batch cannot be bounded by any budget (see failure modes in
  // garbage-collection.md).
  //
  // A percentage, not a fixed number of seconds: the real batch duration is unknown either way, but
  // a fixed reserve exceeding a small configured ceiling would silently disable draining, whereas a
  // percentage always leaves some budget. Truncating to zero is harmless, since the first round is
  // exempt and a zero budget just restores one batch per routine per cycle. Make it a config knob
  // only if some deployment actually needs its own value.
  constexpr int64_t drainBudgetPercentOfCeiling = 80;
  const int64_t drainBudgetSecs =
    (static_cast<int64_t>(m_config.max_cycle_duration_secs) * drainBudgetPercentOfCeiling) / 100;
  // Round numbers are monotonic across the whole run so a cached per-round result is never reused
  // across rounds; 0 is reserved for a direct, non-drain execute() call.
  uint64_t roundSeq = 0;
  while (m_running) {
    m_executionStartTime = nowSecs();
    lc.log(log::DEBUG, "In RoutineRunner::run(): Executing all routines.");
    // Drain: run each routine one batch per round, in a fixed order, so no routine with a long
    // backlog starves another. A routine stays eligible only while its last batch made committed
    // progress on a full batch; the pass ends once nothing has backlog left or the drain budget is
    // reached, and only then do we sleep.
    std::vector<bool> drainEligible(m_routines.size(), true);
    size_t eligibleCount = m_routines.size();
    const uint64_t firstRound = roundSeq + 1;
    uint64_t batchesRun = 0;
    uint64_t committedTotal = 0;
    std::vector<uint64_t> batchesPerRoutine(m_routines.size(), 0);
    std::vector<uint64_t> committedPerRoutine(m_routines.size(), 0);
    bool budgetReached = false;
    const auto budgetSpent = [this, drainBudgetSecs]() {
      return (nowSecs() - m_executionStartTime) >= drainBudgetSecs;
    };
    while (eligibleCount > 0 && m_running && !budgetReached) {
      ++roundSeq;
      for (size_t i = 0; i < m_routines.size(); ++i) {
        if (!drainEligible[i]) {
          continue;
        }
        // The cycle's first round always runs every routine: each one keeps the single batch per
        // cycle it had before the drain existed, however long the routines before it took. From the
        // second round on, the budget is checked before every batch rather than only between
        // rounds, so a cycle overruns its budget by at most one batch instead of one whole round
        // and the drain stays clear of the liveness ceiling even when single batches are slow.
        if (roundSeq != firstRound && budgetSpent()) {
          budgetReached = true;
          break;
        }
        BatchOutcome outcome = safeRunRoutine(*m_routines[i], roundSeq, lc);
        ++batchesRun;
        ++batchesPerRoutine[i];
        committedPerRoutine[i] += outcome.committed;
        committedTotal += outcome.committed;
        if (!m_running) {
          lc.logger()(cta::log::INFO,
                      std::string("Stopping ") + cta::semconv::attr::ServiceNameValues::kCtaMaintd,
                      {
                        {cta::semconv::log::eventName, cta::semconv::log::EventNameValues::kProgramStopping}
          });
          return;
        }
        if (!outcome.drainAgain()) {
          drainEligible[i] = false;
          --eligibleCount;
        }
      }
      // Only a drain that still has backlog is budget-limited. One whose last round drained the
      // last routine just as the budget ran out has nothing left to defer and must not be reported
      // as deferring any.
      if (eligibleCount > 0 && budgetSpent()) {
        budgetReached = true;
      }
    }
    if (budgetReached) {
      lc.log(log::INFO, "In RoutineRunner::run(): drain budget reached; deferring remaining backlog to next cycle.");
      if (cta::telemetry::metrics::ctaMaintdDrainBudgetReachedCount) {
        cta::telemetry::metrics::ctaMaintdDrainBudgetReachedCount->Add(1);
      }
    }
    // One summary of the whole drain, so a multi-round cycle can be read at a glance instead of by
    // aggregating the per-batch lines above. drainedRoutines lists only the routines that actually
    // took more than one batch, as name=batches/committedRows.
    if (roundSeq > firstRound) {
      std::string drainedRoutines;
      for (size_t i = 0; i < m_routines.size(); ++i) {
        if (batchesPerRoutine[i] > 1) {
          if (!drainedRoutines.empty()) {
            drainedRoutines += " ";
          }
          drainedRoutines += m_routines[i]->getName() + "=" + std::to_string(batchesPerRoutine[i]) + "/"
                             + std::to_string(committedPerRoutine[i]);
        }
      }
      log::ScopedParamContainer(lc)
        .add("rounds", roundSeq - firstRound + 1)
        .add("batches", batchesRun)
        .add("committedRows", committedTotal)
        .add("drainedRoutines", drainedRoutines)
        .add("budgetReached", budgetReached)
        .log(log::INFO, "In RoutineRunner::run(): drained backlog over several rounds.");
    }
    m_sleepStartTime = nowSecs();
    sleepBetweenCycles();
  }
  lc.logger()(cta::log::INFO,
              std::string("Stopping ") + cta::semconv::attr::ServiceNameValues::kCtaMaintd,
              {
                {cta::semconv::log::eventName, cta::semconv::log::EventNameValues::kProgramStopping}
  });
  return;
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
