/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "RoutineRunner.hpp"

#include "IRoutine.hpp"
#include "MaintdConfig.hpp"
#include "common/exception/Exception.hpp"
#include "common/log/DummyLogger.hpp"
#include "common/log/LogContext.hpp"
#include "common/log/StringLogger.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace cta::maintd {
namespace {

// Shared record of what the runner did, plus a deterministic stop hook so run() returns before the
// next sleep decision: when the configured number of batches has run, the current batch stops the
// runner and the between-batches shutdown check ends run() immediately.
struct RunTrace {
  std::vector<std::string> calls;
  std::vector<uint64_t> cycles;
  int total = 0;
  int stopAfter = -1;  // -1 == never stop from a batch
  RoutineRunner* runner = nullptr;
  // Set from the runner's thread, read by a test that stops the runner from its own thread.
  std::atomic<bool> sawBatch {false};
};

// Minimal routine whose per-batch outcome is scripted, so the runner's sleep-skip decision can be
// exercised with no scheduler or catalogue. Each call records its name and cycle; outcomes come
// from the script, then from afterScript once the script is exhausted.
class StubRoutine : public IRoutine {
public:
  StubRoutine(std::string name, RunTrace& trace, std::vector<RunOutcome> script, RunOutcome afterScript)
      : m_name(std::move(name)),
        m_trace(trace),
        m_script(std::move(script)),
        m_afterScript(afterScript) {}

  std::string getName() const override { return m_name; }

  void execute() override { runBatch(0); }

  RunOutcome runBatch(uint64_t cycleSeq) override {
    recordCall(cycleSeq);
    const RunOutcome outcome = m_callIndex < m_script.size() ? m_script[m_callIndex] : m_afterScript;
    ++m_callIndex;
    return outcome;
  }

protected:
  void recordCall(uint64_t cycleSeq) {
    m_trace.calls.push_back(m_name);
    m_trace.cycles.push_back(cycleSeq);
    ++m_trace.total;
    m_trace.sawBatch = true;
    if (m_trace.stopAfter >= 0 && m_trace.total >= m_trace.stopAfter && m_trace.runner != nullptr) {
      m_trace.runner->stop();
    }
  }

  std::string m_name;
  RunTrace& m_trace;

private:
  std::vector<RunOutcome> m_script;
  RunOutcome m_afterScript;
  size_t m_callIndex = 0;
};

// A routine that only implements execute(), i.e. keeps IRoutine's default runBatch(). This is what
// every objectstore routine is, so it pins the "one batch per cycle at the configured cadence,
// nothing speeds up" guarantee.
class ExecuteOnlyRoutine : public IRoutine {
public:
  ExecuteOnlyRoutine(std::string name, RunTrace& trace) : m_name(std::move(name)), m_trace(trace) {}

  std::string getName() const override { return m_name; }

  void execute() override {
    m_trace.calls.push_back(m_name);
    ++m_trace.total;
    ++m_executeCalls;
    if (m_trace.stopAfter >= 0 && m_trace.total >= m_trace.stopAfter && m_trace.runner != nullptr) {
      m_trace.runner->stop();
    }
  }

  uint64_t executeCalls() const { return m_executeCalls; }

private:
  std::string m_name;
  RunTrace& m_trace;
  uint64_t m_executeCalls = 0;
};

// A routine whose batch always throws, to pin that safeRunRoutine() contains the failure and that
// an exception never reads as backlog.
class ThrowingRoutine : public StubRoutine {
public:
  ThrowingRoutine(std::string name, RunTrace& trace) : StubRoutine(std::move(name), trace, {}, {}) {}

  RunOutcome runBatch(uint64_t cycleSeq) override {
    recordCall(cycleSeq);
    throw cta::exception::Exception("batch failed on purpose");
  }
};

// Committed progress on a full batch: the only outcome that skips the inter-cycle sleep.
constexpr RunOutcome kProgressiveBacklog {1, 1, true, false};
constexpr RunOutcome kDrained {};

constexpr const char* kSkipLogLine = "backlog remains; starting the next cycle without sleeping";

size_t countOccurrences(const std::string& haystack, const std::string& needle) {
  size_t count = 0;
  for (size_t pos = haystack.find(needle); pos != std::string::npos; pos = haystack.find(needle, pos + 1)) {
    ++count;
  }
  return count;
}

RoutinesConfig shortSleepConfig() {
  RoutinesConfig config;
  // Tests that let the runner reach a sleep keep it short; whether a sleep was skipped is asserted
  // from the runner's own log line, never from timing.
  config.cycle_sleep_interval_secs = 1;
  return config;
}

}  // namespace

// A routine with backlog gets one batch per cycle, with the sleep skipped between cycles until its
// backlog is gone; a drained sibling still runs exactly once in every one of those cycles, in
// declaration order. Cycle numbers are monotonic, which is what keeps per-cycle state (e.g. a
// shared discovery memo) from being reused across cycles.
TEST(RoutineRunner, BacklogSkipsTheSleepUntilDrained) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  RunTrace trace;
  trace.stopAfter = 6;  // three cycles of A,B; the sixth batch stops the runner before any sleep

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A",
                                                   trace,
                                                   std::vector<RunOutcome> {kProgressiveBacklog, kProgressiveBacklog},
                                                   kDrained));
  routines.push_back(std::make_unique<StubRoutine>("B", trace, std::vector<RunOutcome> {}, kDrained));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A", "B", "A", "B", "A", "B"}), trace.calls);
  EXPECT_EQ((std::vector<uint64_t> {1, 1, 2, 2, 3, 3}), trace.cycles);
  // Cycles one and two ended with A's backlog outstanding, so exactly those two skipped the sleep.
  EXPECT_EQ(2u, countOccurrences(sl.getLog(), kSkipLogLine));
}

// A batch that reports no backlog, or progress without a full batch, or a deferral, never shortens
// the sleep: the next cycle comes at the configured cadence.
TEST(RoutineRunner, NonBacklogOutcomesDoNotSkipTheSleep) {
  // Full batch but no committed progress, committed progress but a short batch, and a batch that
  // committed over a full batch yet deferred part of its work: none of the three skips the sleep.
  for (const RunOutcome single : {
         RunOutcome {1, 0, true,  false},
         RunOutcome {1, 1, false, false},
         RunOutcome {1, 1, true,  true }
  }) {
    cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
    cta::log::LogContext lc(sl);

    RunTrace trace;
    trace.stopAfter = 2;  // one batch in each of two cycles, with one real sleep between them

    std::vector<std::unique_ptr<IRoutine>> routines;
    routines.push_back(std::make_unique<StubRoutine>("X", trace, std::vector<RunOutcome> {}, single));

    RoutinesConfig config = shortSleepConfig();
    RoutineRunner runner(config, std::move(routines));
    trace.runner = &runner;
    runner.run(lc);

    EXPECT_EQ((std::vector<uint64_t> {1, 2}), trace.cycles);
    EXPECT_EQ(0u, countOccurrences(sl.getLog(), kSkipLogLine));
  }
}

// A stop() observed between batches ends run() immediately, without ever reaching the sleep, even
// for a routine that would otherwise report an endless backlog.
TEST(RoutineRunner, StopsPromptlyBetweenBatches) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;
  trace.stopAfter = 1;

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<RunOutcome> {}, kProgressiveBacklog));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(1u, trace.calls.size());
}

// A routine that keeps IRoutine's default runBatch() runs execute() exactly once per cycle, and its
// outcome can never skip the sleep. This is the guarantee the objectstore routines rely on: with
// only such routines enabled the cadence is exactly main's one-pass-then-sleep.
TEST(RoutineRunner, DefaultRunBatchRunsExecuteOncePerCycle) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  RunTrace trace;
  trace.stopAfter = 2;  // one execute() in each of two cycles

  auto executeOnly = std::make_unique<ExecuteOnlyRoutine>("E", trace);
  const ExecuteOnlyRoutine* executeOnlyPtr = executeOnly.get();

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::move(executeOnly));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(2u, executeOnlyPtr->executeCalls());
  EXPECT_EQ(0u, countOccurrences(sl.getLog(), kSkipLogLine));
}

// A throwing batch is contained by safeRunRoutine() and never reads as backlog, so it cannot skip
// the sleep; a sibling's backlog still does, and the throwing routine keeps getting its one batch
// in every cycle of the fast pass.
TEST(RoutineRunner, AThrowingBatchDoesNotStopTheRunnerOrReadAsBacklog) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  RunTrace trace;
  trace.stopAfter = 4;  // two cycles of T,S

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<ThrowingRoutine>("T", trace));
  routines.push_back(
    std::make_unique<StubRoutine>("S", trace, std::vector<RunOutcome> {kProgressiveBacklog}, kDrained));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  // The exception must not escape run().
  ASSERT_NO_THROW(runner.run(lc));

  EXPECT_EQ((std::vector<std::string> {"T", "S", "T", "S"}), trace.calls);
  EXPECT_EQ((std::vector<uint64_t> {1, 1, 2, 2}), trace.cycles);
  // Only cycle one, whose S batch reported backlog, skipped the sleep; T's exceptions never did.
  EXPECT_EQ(1u, countOccurrences(sl.getLog(), kSkipLogLine));
}

// A backlog larger than one batch is worked off over back-to-back cycles: each skip is logged with
// that cycle's committed rows. This log line is what the end-to-end retention test on the
// dead-mount GC branch asserts against maintd's log once the pgsched routines opt in, so its
// content is pinned here, where the backlog can be scripted.
TEST(RoutineRunner, MultiBatchBacklogClearsOverBackToBackCycles) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  RunTrace trace;
  // Five batches empty the backlog over cycles one to five (four sleep skips); cycle five sleeps,
  // and cycle six's batch stops the runner.
  trace.stopAfter = 6;

  // Four full batches of 20 committed rows, then the short batch that ends the fast pass.
  const RunOutcome fullBatch {20, 20, true, false};
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(
    std::make_unique<StubRoutine>("Retention",
                                  trace,
                                  std::vector<RunOutcome> {fullBatch, fullBatch, fullBatch, fullBatch, kDrained},
                                  kDrained));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(6u, trace.calls.size());
  EXPECT_EQ((std::vector<uint64_t> {1, 2, 3, 4, 5, 6}), trace.cycles);
  const std::string log = sl.getLog();
  EXPECT_EQ(4u, countOccurrences(log, kSkipLogLine));
  // The skip line carries the cycle's own committed rows, not a running total.
  EXPECT_NE(std::string::npos, log.find("committedRows=\"20\""));
  EXPECT_EQ(std::string::npos, log.find("committedRows=\"80\""));
}

// stop() must interrupt the inter-cycle sleep, not just be noticed after it. The maintenance
// cleanup group is deployed with a cadence of hours, so waiting the interval out would mean the
// pod can only ever be killed rather than shut down.
TEST(RoutineRunner, StopInterruptsTheInterCycleSleep) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;  // no stopAfter: the runner is stopped from this thread, during the sleep

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<RunOutcome> {}, kDrained));

  RoutinesConfig config;
  config.cycle_sleep_interval_secs = 10;
  RoutineRunner runner(config, std::move(routines));

  std::thread runnerThread([&runner, &lc] { runner.run(lc); });
  // The single batch reports no backlog, so the runner is in its sleep moments later.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!trace.sawBatch && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const bool sawBatch = trace.sawBatch;

  // Stop and join unconditionally, before asserting: an ASSERT here would return from the test body
  // with runnerThread still joinable, and ~thread() on a joinable thread terminates the whole test
  // binary instead of reporting a failure.
  const auto stoppedAt = std::chrono::steady_clock::now();
  runner.stop();
  runnerThread.join();
  const auto stopTook = std::chrono::steady_clock::now() - stoppedAt;

  EXPECT_TRUE(sawBatch);
  // Without the wake-up this would only return after the full interval.
  EXPECT_LT(stopTook, std::chrono::seconds(3));
}

// A stop() arriving before run() must be honoured, not overwritten by run()'s own
// m_running = true. Before this was latched, a SIGTERM in that window was lost and a whole cycle
// ran after shutdown had been asked for, which on the maintenance cadence is a long time.
TEST(RoutineRunner, StopBeforeRunExecutesNothing) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;  // no stopAfter: nothing should ever run to trigger it

  auto routine = std::make_unique<ExecuteOnlyRoutine>("A", trace);
  const ExecuteOnlyRoutine* routinePtr = routine.get();

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::move(routine));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  runner.stop();
  runner.run(lc);  // must return at once, having run no batch

  EXPECT_EQ(0u, routinePtr->executeCalls());
  EXPECT_TRUE(trace.calls.empty());
  EXPECT_FALSE(runner.isReady());
  // Never having started, the runner must not report itself unhealthy either.
  EXPECT_TRUE(runner.isLive());
}

}  // namespace cta::maintd
