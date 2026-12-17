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

#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace cta::maintd {
namespace {

// Shared record of what the runner did, plus a stop hook that ends run() deterministically: the
// execution that reaches stopAfter calls stop(), and the runner's check between executions returns
// from run() at once.
struct RunTrace {
  std::vector<std::string> calls;
  int total = 0;
  int stopAfter = -1;  // -1 == never stop from an execution
  RoutineRunner* runner = nullptr;
  // Set from the runner's thread, read by a test that stops the runner from its own thread.
  std::atomic<bool> sawExecution {false};
};

// Routine whose per-execution outcome is scripted, so the sleep-skip decision can be exercised
// with no scheduler or catalogue. Each call records its name and returns the next scripted outcome,
// then afterScript once the script is exhausted.
class StubRoutine : public IRoutine {
public:
  StubRoutine(std::string name, RunTrace& trace, std::vector<Outcome> script, Outcome afterScript)
      : m_name(std::move(name)),
        m_trace(trace),
        m_script(std::move(script)),
        m_afterScript(afterScript) {}

  std::string getName() const override { return m_name; }

  Outcome execute() override {
    recordCall();
    const Outcome outcome = m_callIndex < m_script.size() ? m_script[m_callIndex] : m_afterScript;
    ++m_callIndex;
    return outcome;
  }

protected:
  void recordCall() {
    m_trace.calls.push_back(m_name);
    ++m_trace.total;
    m_trace.sawExecution = true;
    if (m_trace.stopAfter >= 0 && m_trace.total >= m_trace.stopAfter && m_trace.runner != nullptr) {
      m_trace.runner->stop();
    }
  }

  std::string m_name;
  RunTrace& m_trace;

private:
  std::vector<Outcome> m_script;
  Outcome m_afterScript;
  size_t m_callIndex = 0;
};

// A routine whose execution always throws, to pin that safeRunRoutine() contains the failure and
// that an exception never reads as backlog.
class ThrowingRoutine : public StubRoutine {
public:
  ThrowingRoutine(std::string name, RunTrace& trace) : StubRoutine(std::move(name), trace, {}, Outcome::kDone) {}

  Outcome execute() override {
    recordCall();
    throw cta::exception::Exception("execution failed on purpose");
  }
};

// Reports backlog once, then blocks inside the given execution until released, so a test can
// inspect the runner while a cycle is in progress.
class BlockingRoutine : public StubRoutine {
public:
  BlockingRoutine(std::string name, RunTrace& trace, int blockOnCall)
      : StubRoutine(std::move(name), trace, {Outcome::kMoreWork}, Outcome::kDone),
        m_blockOnCall(blockOnCall) {}

  Outcome execute() override {
    const Outcome outcome = StubRoutine::execute();
    if (++m_calls == m_blockOnCall) {
      blocking = true;
      while (!release) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    }
    return outcome;
  }

  std::atomic<bool> blocking {false};
  std::atomic<bool> release {false};

private:
  const int m_blockOnCall;
  int m_calls = 0;
};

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

// A routine with backlog (kMoreWork) gets one execution per cycle, with the sleep skipped between
// cycles until its backlog is gone; a drained sibling still runs exactly once in every one of those
// cycles, in declaration order.
TEST(RoutineRunner, BacklogSkipsTheSleepUntilDrained) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  RunTrace trace;
  trace.stopAfter = 6;  // three cycles of A,B; the sixth execution stops the runner before any sleep

  using Outcome = IRoutine::Outcome;
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A",
                                                   trace,
                                                   std::vector<Outcome> {Outcome::kMoreWork, Outcome::kMoreWork},
                                                   Outcome::kDone));
  routines.push_back(std::make_unique<StubRoutine>("B", trace, std::vector<Outcome> {}, Outcome::kDone));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A", "B", "A", "B", "A", "B"}), trace.calls);
  // Cycles one and two ended with A's backlog outstanding, so exactly those two skipped the sleep.
  EXPECT_EQ(2u, countOccurrences(sl.getLog(), kSkipLogLine));
}

// kIdle and kDone never shorten the sleep: the next cycle comes at the configured cadence. This is
// the guarantee the unmeasured routines rely on; with only such routines enabled the cadence is
// exactly main's one-pass-then-sleep.
TEST(RoutineRunner, IdleAndDoneDoNotSkipTheSleep) {
  using Outcome = IRoutine::Outcome;
  for (const Outcome single : {Outcome::kIdle, Outcome::kDone}) {
    cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
    cta::log::LogContext lc(sl);

    RunTrace trace;
    trace.stopAfter = 2;  // one execution in each of two cycles, with one real sleep between them

    std::vector<std::unique_ptr<IRoutine>> routines;
    routines.push_back(std::make_unique<StubRoutine>("X", trace, std::vector<Outcome> {}, single));

    RoutinesConfig config = shortSleepConfig();
    RoutineRunner runner(config, std::move(routines));
    trace.runner = &runner;
    runner.run(lc);

    EXPECT_EQ(2, trace.total);
    EXPECT_EQ(0u, countOccurrences(sl.getLog(), kSkipLogLine));
  }
}

// A stop() observed between executions ends run() immediately, without ever reaching the sleep,
// even for a routine that would otherwise report an endless backlog.
TEST(RoutineRunner, StopsPromptlyBetweenExecutions) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;
  trace.stopAfter = 1;

  using Outcome = IRoutine::Outcome;
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<Outcome> {}, Outcome::kMoreWork));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(1u, trace.calls.size());
}

// A throwing execution is contained by safeRunRoutine() and never reads as backlog, so it cannot
// skip the sleep; a sibling's backlog still does, and the throwing routine keeps getting its one
// execution in every cycle of the fast pass.
TEST(RoutineRunner, AThrowingExecutionDoesNotStopTheRunnerOrReadAsBacklog) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  RunTrace trace;
  trace.stopAfter = 4;  // two cycles of T,S

  using Outcome = IRoutine::Outcome;
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<ThrowingRoutine>("T", trace));
  routines.push_back(
    std::make_unique<StubRoutine>("S", trace, std::vector<Outcome> {Outcome::kMoreWork}, Outcome::kDone));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  // The exception must not escape run().
  ASSERT_NO_THROW(runner.run(lc));

  EXPECT_EQ((std::vector<std::string> {"T", "S", "T", "S"}), trace.calls);
  // Only cycle one, whose S execution reported backlog, skipped the sleep; T's exceptions never did.
  EXPECT_EQ(1u, countOccurrences(sl.getLog(), kSkipLogLine));
}

// A backlog larger than one execution is worked off over back-to-back cycles. The skip log line is
// what the end-to-end retention test on the dead-mount GC branch asserts against maintd's log once
// the pgsched routines opt in, so its content is pinned here, where the backlog can be scripted.
TEST(RoutineRunner, MultiCycleBacklogClearsOverBackToBackCycles) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  RunTrace trace;
  // Five executions empty the backlog over cycles one to five (four sleep skips); cycle five
  // sleeps, and cycle six's execution stops the runner.
  trace.stopAfter = 6;

  using Outcome = IRoutine::Outcome;
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("Retention",
                                                   trace,
                                                   std::vector<Outcome> {Outcome::kMoreWork,
                                                                         Outcome::kMoreWork,
                                                                         Outcome::kMoreWork,
                                                                         Outcome::kMoreWork,
                                                                         Outcome::kDone},
                                                   Outcome::kDone));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(6u, trace.calls.size());
  EXPECT_EQ(4u, countOccurrences(sl.getLog(), kSkipLogLine));
}

// stop() must interrupt the inter-cycle sleep, not just be noticed after it. The maintenance
// cleanup group is deployed with a cadence of hours, so waiting the interval out would mean the
// pod can only ever be killed rather than shut down.
TEST(RoutineRunner, StopInterruptsTheInterCycleSleep) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;  // no stopAfter: the runner is stopped from this thread, during the sleep

  using Outcome = IRoutine::Outcome;
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<Outcome> {}, Outcome::kDone));

  RoutinesConfig config;
  config.cycle_sleep_interval_secs = 10;
  RoutineRunner runner(config, std::move(routines));

  std::thread runnerThread([&runner, &lc] { runner.run(lc); });
  // The single execution reports no backlog, so the runner is in its sleep moments later.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!trace.sawExecution && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const bool sawExecution = trace.sawExecution;

  // Stop and join unconditionally, before asserting: an ASSERT here would return from the test body
  // with runnerThread still joinable, and ~thread() on a joinable thread terminates the whole test
  // binary instead of reporting a failure.
  const auto stoppedAt = std::chrono::steady_clock::now();
  runner.stop();
  runnerThread.join();
  const auto stopTook = std::chrono::steady_clock::now() - stoppedAt;

  EXPECT_TRUE(sawExecution);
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

  using Outcome = IRoutine::Outcome;
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<Outcome> {}, Outcome::kDone));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  runner.stop();
  runner.run(lc);  // must return at once, having run nothing

  EXPECT_TRUE(trace.calls.empty());
  EXPECT_FALSE(runner.isReady());
  // Never having started, the runner must not report itself unhealthy either.
  EXPECT_TRUE(runner.isLive());
}

// A cycle that follows a skipped sleep is still judged against max_cycle_duration_secs, not
// against the sleep interval. A long recovery cycle is exactly when a false "not live" would have
// the liveness probe restart maintd, so the sleep timestamp must only be stamped when a sleep
// really follows.
TEST(RoutineRunner, LivenessDuringAFastCycleUsesTheCycleCeiling) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;  // no stopAfter: the runner is stopped from this thread

  auto blocker = std::make_unique<BlockingRoutine>("A", trace, 2);
  BlockingRoutine* blockerPtr = blocker.get();
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::move(blocker));

  RoutinesConfig config;
  config.cycle_sleep_interval_secs = 1;
  config.max_cycle_duration_secs = 600;
  RoutineRunner runner(config, std::move(routines));

  std::thread runnerThread([&runner, &lc] { runner.run(lc); });
  // Cycle one reports backlog and skips the sleep, then cycle two blocks inside its execution.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!blockerPtr->blocking && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const bool reachedSecondExecution = blockerPtr->blocking;
  // Hold cycle two past cycle_sleep_interval_secs + 5, the ceiling isLive() applies to a sleep. The
  // wait is real time: isLive() reads a whole-second clock and the margin is a constant.
  std::this_thread::sleep_for(std::chrono::milliseconds(6500));
  const bool liveMidCycle = runner.isLive();

  // Release and join before asserting: see StopInterruptsTheInterCycleSleep.
  blockerPtr->release = true;
  runner.stop();
  runnerThread.join();

  EXPECT_TRUE(reachedSecondExecution);
  EXPECT_TRUE(liveMidCycle);
}

}  // namespace cta::maintd
