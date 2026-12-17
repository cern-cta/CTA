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

// Routine that only records that it ran. How much work one execution does is the routine's own
// business (IRoutine::execute()), so there is nothing here for the runner to react to: these tests
// cover the cycle loop and shutdown, never any routine's internal pacing.
class StubRoutine : public IRoutine {
public:
  StubRoutine(std::string name, RunTrace& trace) : m_name(std::move(name)), m_trace(trace) {}

  std::string getName() const override { return m_name; }

  void execute() override { recordCall(); }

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
};

// A routine whose execution always throws, to pin that safeRunRoutine() contains the failure.
class ThrowingRoutine : public StubRoutine {
public:
  ThrowingRoutine(std::string name, RunTrace& trace) : StubRoutine(std::move(name), trace) {}

  void execute() override {
    recordCall();
    throw cta::exception::Exception("execution failed on purpose");
  }
};

// Blocks inside its execution until released, so a test can inspect the runner while a cycle is in
// progress. This is what a routine draining its own backlog looks like from the runner's side.
class BlockingRoutine : public StubRoutine {
public:
  BlockingRoutine(std::string name, RunTrace& trace) : StubRoutine(std::move(name), trace) {}

  void execute() override {
    StubRoutine::execute();
    blocking = true;
    while (!release) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }

  std::atomic<bool> blocking {false};
  std::atomic<bool> release {false};
};

RoutinesConfig shortSleepConfig() {
  RoutinesConfig config;
  config.cycle_sleep_interval_secs = 1;
  return config;
}

}  // namespace

// Every cycle runs every routine exactly once, in declaration order, whatever the routines did.
// The runner is told nothing about a routine's work, so nothing a routine does can change the
// cadence. This is what keeps every backend on precisely its configured interval.
TEST(RoutineRunner, EveryCycleRunsEveryRoutineOnceInOrder) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;
  trace.stopAfter = 6;  // three cycles of A,B

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace));
  routines.push_back(std::make_unique<StubRoutine>("B", trace));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A", "B", "A", "B", "A", "B"}), trace.calls);
}

// A throwing execution is contained by safeRunRoutine(): the cycle carries on to the next routine,
// the exception never escapes run(), and the failing routine keeps getting its one execution per
// cycle rather than being dropped from the rotation.
TEST(RoutineRunner, AThrowingExecutionDoesNotStopTheRunner) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;
  trace.stopAfter = 4;  // two cycles of T,S

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<ThrowingRoutine>("T", trace));
  routines.push_back(std::make_unique<StubRoutine>("S", trace));

  RoutinesConfig config = shortSleepConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  ASSERT_NO_THROW(runner.run(lc));

  EXPECT_EQ((std::vector<std::string> {"T", "S", "T", "S"}), trace.calls);
}

// A stop() observed between executions ends run() immediately, without reaching the sleep and
// without running the routines that come after it in the cycle.
TEST(RoutineRunner, StopsPromptlyBetweenExecutions) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;
  trace.stopAfter = 1;

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace));
  routines.push_back(std::make_unique<StubRoutine>("B", trace));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A"}), trace.calls);
}

// stop() must interrupt the inter-cycle sleep, not just be noticed after it. The maintenance
// cleanup group is deployed with a cadence of hours, so waiting the interval out would mean the
// pod can only ever be killed rather than shut down.
TEST(RoutineRunner, StopInterruptsTheInterCycleSleep) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;  // no stopAfter: the runner is stopped from this thread, during the sleep

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace));

  RoutinesConfig config;
  config.cycle_sleep_interval_secs = 10;
  RoutineRunner runner(config, std::move(routines));

  std::thread runnerThread([&runner, &lc] { runner.run(lc); });
  // The single execution returns at once, so the runner is in its sleep moments later.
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

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  runner.stop();
  runner.run(lc);  // must return at once, having run nothing

  EXPECT_TRUE(trace.calls.empty());
  EXPECT_FALSE(runner.isReady());
  // Never having started, the runner must not report itself unhealthy either.
  EXPECT_TRUE(runner.isLive());
}

// A routine draining its own backlog holds the cycle for as long as its own budget allows, and
// that cycle must be judged against max_cycle_duration_secs, never against the sleep interval.
// This is the liveness contract the whole internal-drain design rests on: a long recovery
// execution is exactly when a false "not live" would have the probe restart maintd mid recovery.
TEST(RoutineRunner, LivenessDuringALongExecutionUsesTheCycleCeiling) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  RunTrace trace;  // no stopAfter: the runner is stopped from this thread

  auto blocker = std::make_unique<BlockingRoutine>("A", trace);
  BlockingRoutine* blockerPtr = blocker.get();
  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::move(blocker));

  RoutinesConfig config;
  config.cycle_sleep_interval_secs = 1;
  config.max_cycle_duration_secs = 600;
  RoutineRunner runner(config, std::move(routines));

  std::thread runnerThread([&runner, &lc] { runner.run(lc); });
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!blockerPtr->blocking && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const bool reachedExecution = blockerPtr->blocking;
  // Hold the execution past cycle_sleep_interval_secs + 5, the ceiling isLive() applies to a sleep.
  // The wait is real time: isLive() reads a whole-second clock and the margin is a constant.
  std::this_thread::sleep_for(std::chrono::milliseconds(6500));
  const bool liveMidCycle = runner.isLive();

  // Release and join before asserting: see StopInterruptsTheInterCycleSleep.
  blockerPtr->release = true;
  runner.stop();
  runnerThread.join();

  EXPECT_TRUE(reachedExecution);
  EXPECT_TRUE(liveMidCycle);
}

}  // namespace cta::maintd
