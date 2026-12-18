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
#include <opentelemetry/common/attribute_value.h>
#include <opentelemetry/context/runtime_context.h>
#include <opentelemetry/nostd/string_view.h>
#include <signal.h>
#include <string>
#include <sys/prctl.h>
#include <utility>
#include <vector>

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

void RoutineRunner::safeRunRoutine(IRoutine& routine, cta::log::LogContext& lc) const {
  log::ScopedParamContainer params(lc);
  params.add("routine", routine.getName());
  cta::utils::Timer t;
  // Set only on a throw, so a successful run records no error.type at all.
  const char* errorType = nullptr;
  try {
    lc.log(log::INFO, "In RoutineRunner::safeRunRoutine(): Routine started");
    routine.execute();
    lc.log(log::INFO, "In RoutineRunner::safeRunRoutine(): Routine finished");
  } catch (cta::exception::Exception& ex) {
    errorType = cta::semconv::attr::ErrorTypeValues::kException;
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(log::ERROR, "In RoutineRunner::safeRunRoutine(): received an exception. Backtrace follows.");
    lc.logBacktrace(log::INFO, ex.backtrace());
  } catch (std::exception& ex) {
    errorType = cta::semconv::attr::ErrorTypeValues::kException;
    params.add(semconv::log::exceptionMessage, ex.what());
    lc.log(log::ERROR, "In RoutineRunner::safeRunRoutine(): received a std::exception.");
  } catch (...) {
    errorType = cta::semconv::attr::ErrorTypeValues::kException;
    lc.log(log::ERROR, "In RoutineRunner::safeRunRoutine(): received an unknown exception.");
  }
  using Attribute = std::pair<opentelemetry::nostd::string_view, opentelemetry::common::AttributeValue>;
  const auto routineName = routine.getName();
  std::vector<Attribute> attributes;
  attributes.reserve(2);
  attributes.emplace_back(cta::semconv::attr::kCtaRoutineName, routineName);
  if (errorType != nullptr) {
    attributes.emplace_back(cta::semconv::attr::kErrorType, errorType);
  }
  // Recorded on every path, so the histogram count is also the run count.
  cta::telemetry::metrics::ctaMaintdRoutineDuration->Record(t.msecs(),
                                                            attributes,
                                                            opentelemetry::context::RuntimeContext::GetCurrent());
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
  while (!stopToken.stop_requested()) {
    m_executionStartTime = nowSecs();
    lc.log(log::DEBUG, "In RoutineRunner::run(): Executing all routines.");
    for (const auto& routine : m_routines) {
      safeRunRoutine(*routine, lc);
      if (stopToken.stop_requested()) {
        m_running = false;
        logProgramStopping(lc);
        return;
      }
    }
    // isLive() tells executing from sleeping by whichever of the two timestamps is newer.
    m_sleepStartTime = nowSecs();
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
