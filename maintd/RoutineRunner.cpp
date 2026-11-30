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

namespace {

// Don't say this out loud
int64_t nowSecs() {
  return std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

// Per-routine bookkeeping for one cycle's drain.
struct RoutineDrain {
  bool eligible = true;
  uint64_t batches = 0;
  uint64_t committed = 0;
};

// "name=batches/committedRows", listing only the routines that took more than one batch.
std::string describeDrainedRoutines(const std::vector<std::unique_ptr<IRoutine>>& routines,
                                    const std::vector<RoutineDrain>& drain) {
  std::string description;
  for (size_t i = 0; i < routines.size(); ++i) {
    if (drain[i].batches > 1) {
      if (!description.empty()) {
        description += " ";
      }
      description +=
        routines[i]->getName() + "=" + std::to_string(drain[i].batches) + "/" + std::to_string(drain[i].committed);
    }
  }
  return description;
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
  m_stopRequested = true;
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
    return m_stopRequested.load();
  });
}

RunOutcome RoutineRunner::safeRunRoutine(IRoutine& routine, uint64_t roundSeq, cta::log::LogContext& lc) const {
  log::ScopedParamContainer params(lc);
  params.add("routine", routine.getName()).add("round", roundSeq);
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
    RunOutcome outcome = routine.runBatch(roundSeq);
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
  // A stop() between construction and here must not be overwritten by m_running = true, or a whole
  // cycle runs after shutdown was already asked for.
  if (m_stopRequested) {
    logProgramStopping(lc);
    return;
  }
  m_running = true;
  lc.logger()(cta::log::INFO,
              std::string("Started ") + cta::semconv::attr::ServiceNameValues::kCtaMaintd,
              {
                {cta::semconv::log::eventName, cta::semconv::log::EventNameValues::kProgramStarted}
  });
  // Budget for STARTING batches, under isLive()'s ceiling (max_cycle_duration_secs, after which
  // the health endpoint reports the process unhealthy). The rest of the ceiling reserves time for
  // the batch still running when the budget expires; the inter-cycle sleep has its own liveness
  // window, so it needs no reserve here.
  //
  // Sized against a real batch, not against the draining window: a bounded cleanup batch is one
  // transaction over at most batch_size rows, so seconds at worst, and the 180s left by 80% of the
  // 900s default covers that by two orders of magnitude. Reserving more would only cut recovery
  // throughput, and would not help in the one case that could actually overrun, a batch blocked on
  // a lock, which no percentage bounds (see garbage-collection.md). A percentage rather than fixed
  // seconds so a small configured ceiling cannot leave a negative reserve and silently disable
  // draining.
  //
  // Objectstore never reads this: its routines keep the default runBatch(), so nothing is ever
  // eligible for a second round and budgetSpent() is not called.
  constexpr int64_t drainBudgetPercentOfCeiling = 80;
  const int64_t drainBudgetSecs =
    (static_cast<int64_t>(m_config.max_cycle_duration_secs) * drainBudgetPercentOfCeiling) / 100;
  // Monotonic across the whole run, so a per-round cache is never reused across rounds. 0 is
  // reserved for a direct, non-drain execute() call.
  uint64_t roundSeq = 0;
  while (!m_stopRequested) {
    m_executionStartTime = nowSecs();
    lc.log(log::DEBUG, "In RoutineRunner::run(): Executing all routines.");
    std::vector<RoutineDrain> drain(m_routines.size());
    size_t eligibleCount = m_routines.size();
    const uint64_t firstRound = roundSeq + 1;
    uint64_t batchesRun = 0;
    uint64_t committedTotal = 0;
    // Highest round that actually ran a batch. Not roundSeq, which also counts a round the budget
    // abandoned before its first batch, and which the drain summary would then overstate.
    uint64_t lastRoundWithWork = 0;
    bool budgetReached = false;
    const auto budgetSpent = [this, drainBudgetSecs] { return (nowSecs() - m_executionStartTime) >= drainBudgetSecs; };
    // Drain: one batch per eligible routine per round, so a long backlog in one routine cannot
    // starve the others.
    while (eligibleCount > 0 && !m_stopRequested && !budgetReached) {
      ++roundSeq;
      // Rotate which routine each round starts with. The budget cuts a round partway through, so a
      // fixed start would always cut the same tail and hand the routines before it systematically
      // more of the extra batches. Round one starts at 0, so the common single-round cycle still
      // logs in declaration order.
      const size_t startOffset = (roundSeq - firstRound) % m_routines.size();
      for (size_t n = 0; n < m_routines.size(); ++n) {
        const size_t i = (startOffset + n) % m_routines.size();
        if (!drain[i].eligible) {
          continue;
        }
        // The first round is exempt, so every routine keeps the one batch per cycle it had before
        // the drain existed. Later rounds check before each batch, not just between rounds, which
        // bounds an overrun to one batch instead of a whole round.
        if (roundSeq != firstRound && budgetSpent()) {
          budgetReached = true;
          break;
        }
        const RunOutcome outcome = safeRunRoutine(*m_routines[i], roundSeq, lc);
        ++batchesRun;
        lastRoundWithWork = roundSeq;
        ++drain[i].batches;
        drain[i].committed += outcome.committed;
        committedTotal += outcome.committed;
        if (m_stopRequested) {
          m_running = false;
          logProgramStopping(lc);
          return;
        }
        // Always true for a routine that did not opt into draining, whose default outcome has
        // committed == 0 (see IRoutine::runBatch). With every routine struck off in round one,
        // eligibleCount reaches 0, so the round loop ends and neither the budget nor the drain
        // summary is ever evaluated: an objectstore cycle is one round, as before.
        if (!outcome.drainAgain()) {
          drain[i].eligible = false;
          --eligibleCount;
        }
      }
      // Budget-limited only while backlog remains: a drain that emptied its last routine just as
      // the budget ran out has nothing to defer and must not be reported as deferring any.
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
    if (lastRoundWithWork > firstRound) {
      log::ScopedParamContainer(lc)
        .add("rounds", lastRoundWithWork - firstRound + 1)
        .add("batches", batchesRun)
        .add("committedRows", committedTotal)
        .add("drainedRoutines", describeDrainedRoutines(m_routines, drain))
        .add("budgetReached", budgetReached)
        .log(log::INFO, "In RoutineRunner::run(): drained backlog over several rounds.");
    }
    m_sleepStartTime = nowSecs();
    sleepBetweenCycles();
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
