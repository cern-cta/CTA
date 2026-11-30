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

// Shared record of what the drain did, plus a deterministic stop hook so run() returns before the
// inter-cycle sleep: when the configured number of batches has run, the current batch stops the runner
// and the drain loop's between-batches shutdown check ends run() immediately.
struct DrainTrace {
  std::vector<std::string> calls;
  std::vector<uint64_t> rounds;
  int total = 0;
  int stopAfter = -1;  // -1 == never stop from a batch
  RoutineRunner* runner = nullptr;
  // Set from the runner's thread, read by a test that stops the runner from its own thread.
  std::atomic<bool> sawBatch {false};
};

// Minimal routine whose per-batch outcome is scripted, so the runner's drain loop can be exercised
// with no scheduler or catalogue. Each call records its name and round; outcomes come from the
// script, then from afterScript once the script is exhausted.
class StubRoutine : public IRoutine {
public:
  StubRoutine(std::string name, DrainTrace& trace, std::vector<RunOutcome> script, RunOutcome afterScript)
      : m_name(std::move(name)),
        m_trace(trace),
        m_script(std::move(script)),
        m_afterScript(afterScript) {}

  std::string getName() const override { return m_name; }

  void execute() override { runBatch(0); }

  RunOutcome runBatch(uint64_t roundSeq) override {
    recordCall(roundSeq);
    const RunOutcome outcome = m_callIndex < m_script.size() ? m_script[m_callIndex] : m_afterScript;
    ++m_callIndex;
    return outcome;
  }

protected:
  void recordCall(uint64_t roundSeq) {
    m_trace.calls.push_back(m_name);
    m_trace.rounds.push_back(roundSeq);
    ++m_trace.total;
    m_trace.sawBatch = true;
    if (m_trace.stopAfter >= 0 && m_trace.total >= m_trace.stopAfter && m_trace.runner != nullptr) {
      m_trace.runner->stop();
    }
  }

  std::string m_name;
  DrainTrace& m_trace;

private:
  std::vector<RunOutcome> m_script;
  RunOutcome m_afterScript;
  size_t m_callIndex = 0;
};

// A routine that only implements execute(), i.e. keeps IRoutine's default runBatch(). This is what
// every objectstore routine is, so it pins the "one batch per cycle, nothing drains" guarantee.
class ExecuteOnlyRoutine : public IRoutine {
public:
  ExecuteOnlyRoutine(std::string name, DrainTrace& trace) : m_name(std::move(name)), m_trace(trace) {}

  std::string getName() const override { return m_name; }

  void execute() override {
    m_trace.calls.push_back(m_name);
    ++m_trace.total;
    ++m_executeCalls;
  }

  uint64_t executeCalls() const { return m_executeCalls; }

private:
  std::string m_name;
  DrainTrace& m_trace;
  uint64_t m_executeCalls = 0;
};

// A routine whose batch always throws, to pin that safeRunRoutine() contains the failure and ends
// that routine's drain rather than retrying it in a tight loop.
class ThrowingRoutine : public StubRoutine {
public:
  ThrowingRoutine(std::string name, DrainTrace& trace) : StubRoutine(std::move(name), trace, {}, {}) {}

  RunOutcome runBatch(uint64_t roundSeq) override {
    recordCall(roundSeq);
    throw cta::exception::Exception("batch failed on purpose");
  }
};

// A routine whose single run takes longer than the entire cycle ceiling, to prove the budget
// cannot cost a routine its run.
class SlowRoutine : public StubRoutine {
public:
  SlowRoutine(std::string name, DrainTrace& trace, std::chrono::milliseconds duration)
      : StubRoutine(std::move(name), trace, {}, {}),
        m_duration(duration) {}

  RunOutcome runBatch(uint64_t roundSeq) override {
    std::this_thread::sleep_for(m_duration);
    return StubRoutine::runBatch(roundSeq);
  }

private:
  std::chrono::milliseconds m_duration;
};

// Committed progress on a full batch: the only outcome that earns another round.
constexpr RunOutcome kProgressiveBacklog {1, 1, true, false};
constexpr RunOutcome kDrained {};

RoutinesConfig fastCycleConfig() {
  RoutinesConfig config;
  // A one second ceiling makes the drain budget (four fifths of it, truncated) zero, so the drain
  // stops after the first round, which is exempt from the budget. One second of sleep keeps the
  // two-cycle tests quick.
  config.max_cycle_duration_secs = 1;
  config.cycle_sleep_interval_secs = 1;
  return config;
}

}  // namespace

// The drain runs each eligible routine one batch per round, repeats a routine only while its last
// run committed progress with more to do, and numbers rounds monotonically. Round two starts with
// B because each round rotates its starting routine, so A,B becomes B,A.
TEST(RoutineRunner, DrainsRoundRobinRepeatingOnlyProgressiveBacklog) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  DrainTrace trace;
  trace.stopAfter = 5;  // expected order A,B then B,A then A

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A",
                                                   trace,
                                                   std::vector<RunOutcome> {kProgressiveBacklog, kProgressiveBacklog},
                                                   kDrained));
  routines.push_back(
    std::make_unique<StubRoutine>("B", trace, std::vector<RunOutcome> {kProgressiveBacklog}, kDrained));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A", "B", "B", "A", "A"}), trace.calls);
  EXPECT_EQ((std::vector<uint64_t> {1, 1, 2, 2, 3}), trace.rounds);
}

// A batch that reports no backlog, or progress without a full batch, is not given another turn this
// cycle even while a sibling routine keeps the drain going.
TEST(RoutineRunner, DoesNotRepeatABatchWithoutProgressiveBacklog) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  // Full batch but no committed progress, committed progress but a short batch, and a batch that
  // committed over a full batch yet deferred part of its work: none of the three repeats.
  for (const RunOutcome single : {
         RunOutcome {1, 0, true,  false},
         RunOutcome {1, 1, false, false},
         RunOutcome {1, 1, true,  true }
  }) {
    DrainTrace trace;
    trace.stopAfter = 4;  // X once, then S three times keeps the drain alive across three rounds

    std::vector<std::unique_ptr<IRoutine>> routines;
    routines.push_back(std::make_unique<StubRoutine>("X", trace, std::vector<RunOutcome> {}, single));
    routines.push_back(std::make_unique<StubRoutine>("S",
                                                     trace,
                                                     std::vector<RunOutcome> {kProgressiveBacklog, kProgressiveBacklog},
                                                     kDrained));

    RoutinesConfig config;
    RoutineRunner runner(config, std::move(routines));
    trace.runner = &runner;
    runner.run(lc);

    EXPECT_EQ(1, std::count(trace.calls.begin(), trace.calls.end(), std::string("X")));
    EXPECT_EQ(3, std::count(trace.calls.begin(), trace.calls.end(), std::string("S")));
  }
}

// A stop() observed between batches ends run() immediately, without ever reaching the sleep, even
// for a routine that would otherwise report an endless backlog.
TEST(RoutineRunner, StopsPromptlyBetweenBatches) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  DrainTrace trace;
  trace.stopAfter = 1;

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<RunOutcome> {}, kProgressiveBacklog));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(1u, trace.calls.size());
}

// A routine that keeps IRoutine's default runBatch() runs execute() exactly once per cycle and is
// never given a second batch, however long a sibling routine keeps the drain going. This is the
// guarantee the objectstore routines rely on.
TEST(RoutineRunner, DefaultRunBatchRunsExecuteOncePerCycle) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  DrainTrace trace;
  trace.stopAfter = 4;  // E once, then S for the remaining three batches

  auto executeOnly = std::make_unique<ExecuteOnlyRoutine>("E", trace);
  const ExecuteOnlyRoutine* executeOnlyPtr = executeOnly.get();

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::move(executeOnly));
  routines.push_back(std::make_unique<StubRoutine>("S", trace, std::vector<RunOutcome> {}, kProgressiveBacklog));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(1u, executeOnlyPtr->executeCalls());
  EXPECT_EQ(1, std::count(trace.calls.begin(), trace.calls.end(), std::string("E")));
  EXPECT_EQ(3, std::count(trace.calls.begin(), trace.calls.end(), std::string("S")));
}

// A throwing batch is contained by safeRunRoutine(), ends that routine's drain for the cycle, and
// does not disturb the other routines' rounds.
TEST(RoutineRunner, AThrowingBatchEndsThatRoutinesDrainOnly) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  DrainTrace trace;
  trace.stopAfter = 4;  // T once, then S for the remaining three batches

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<ThrowingRoutine>("T", trace));
  routines.push_back(std::make_unique<StubRoutine>("S", trace, std::vector<RunOutcome> {}, kProgressiveBacklog));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  // The exception must not escape run().
  ASSERT_NO_THROW(runner.run(lc));

  EXPECT_EQ(1, std::count(trace.calls.begin(), trace.calls.end(), std::string("T")));
  EXPECT_EQ(3, std::count(trace.calls.begin(), trace.calls.end(), std::string("S")));
}

// The drain budget bounds a cycle: a routine reporting an endless backlog still gets exactly one
// batch per cycle once the budget is spent, and the next cycle starts a fresh drain. The round
// numbers stay monotonic across cycles, which is what keeps a per-round cache from being reused.
TEST(RoutineRunner, DrainBudgetBoundsTheCycleAndRoundsStayMonotonic) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  DrainTrace trace;
  trace.stopAfter = 2;  // one batch in each of two cycles

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<RunOutcome> {}, kProgressiveBacklog));

  RoutinesConfig config = fastCycleConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A", "A"}), trace.calls);
  EXPECT_EQ((std::vector<uint64_t> {1, 2}), trace.rounds);
  // Backlog really was left behind, so the budget report belongs in the log.
  EXPECT_NE(std::string::npos, sl.getLog().find("drain budget reached"));
}

// A cycle whose last round drains the last routine must not report a budget-limited drain, even
// when it crosses the budget while doing so: there is no remaining backlog to defer.
TEST(RoutineRunner, DoesNotReportBudgetWhenTheDrainCompleted) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  DrainTrace trace;
  // The routine drains on its first batch, so cycle one ends with nothing eligible while already
  // over budget: that is the case that must stay silent. Cycle two's batch stops the runner, which
  // is also what lets run() return.
  trace.stopAfter = 2;

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<RunOutcome> {}, kDrained));

  // Budget zero: the cycle is over budget the moment its first round ends, yet nothing is left.
  RoutinesConfig config = fastCycleConfig();
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(2u, trace.calls.size());
  EXPECT_EQ(std::string::npos, sl.getLog().find("drain budget reached"));
}

// stop() must interrupt the inter-cycle sleep, not just be noticed after it. The maintenance
// cleanup group is deployed with a cadence of hours, so waiting the interval out would mean the
// pod can only ever be killed rather than shut down.
TEST(RoutineRunner, StopInterruptsTheInterCycleSleep) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  DrainTrace trace;  // no stopAfter: the runner is stopped from this thread, during the sleep

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<RunOutcome> {}, kDrained));

  RoutinesConfig config;
  config.cycle_sleep_interval_secs = 10;
  RoutineRunner runner(config, std::move(routines));

  std::thread runnerThread([&runner, &lc] { runner.run(lc); });
  // The single batch drains immediately, so the runner is in its sleep moments later.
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

  DrainTrace trace;  // no stopAfter: nothing should ever run to trigger it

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

// The guarantee the drain must never break: every routine gets its one batch per cycle, however
// little budget is left. Round one is exempt from the budget precisely so that an exhausted budget
// can only deny EXTRA batches, never a routine's first. Run with a zero budget and routines that
// all report endless backlog, so the budget is already spent when round one starts.
TEST(RoutineRunner, EveryRoutineRunsOnceEvenWithTheBudgetExhausted) {
  cta::log::StringLogger sl("dummy", "RoutineRunnerTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);

  DrainTrace trace;
  trace.stopAfter = 3;  // the third batch ends round one and stops the runner

  std::vector<std::unique_ptr<IRoutine>> routines;
  for (const char* name : {"A", "B", "C"}) {
    routines.push_back(std::make_unique<StubRoutine>(name, trace, std::vector<RunOutcome> {}, kProgressiveBacklog));
  }

  RoutinesConfig config = fastCycleConfig();  // max_cycle_duration_secs 1, so the budget is 0
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  // All three ran, in order, and all within round one: the zero budget denied only further rounds.
  EXPECT_EQ((std::vector<std::string> {"A", "B", "C"}), trace.calls);
  EXPECT_EQ((std::vector<uint64_t> {1, 1, 1}), trace.rounds);
}

// Even when ONE routine's single run outlasts max_cycle_duration_secs, every routine still runs.
// Each run here sleeps 1.1s against a 1s ceiling, so the first run alone blows the ceiling and the
// budget (zero, being 80% of 1s truncated) is spent before the cycle even starts. Round one is
// exempt from the budget precisely so that this cannot cost the second routine its run: without
// that exemption B would be skipped and its queue would never be collected.
TEST(RoutineRunner, EveryRoutineRunsEvenWhenOneRunExceedsTheCycleCeiling) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  DrainTrace trace;
  trace.stopAfter = 2;  // the second run ends round one and stops the runner

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(std::make_unique<SlowRoutine>("A", trace, std::chrono::milliseconds(1100)));
  routines.push_back(std::make_unique<SlowRoutine>("B", trace, std::chrono::milliseconds(1100)));

  RoutinesConfig config = fastCycleConfig();  // max_cycle_duration_secs 1, so the budget is 0
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A", "B"}), trace.calls);
  EXPECT_EQ((std::vector<uint64_t> {1, 1}), trace.rounds);
}

// Each round starts with a different routine. A fixed start would make the budget, which cuts a
// round partway through, always cut the same tail: the routines before it would collect
// systematically more of the extra batches while the last ones got only their guaranteed first.
// Two full rounds with three routines must therefore read A,B,C then B,C,A.
TEST(RoutineRunner, RoundsRotateWhichRoutineGoesFirst) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  DrainTrace trace;
  trace.stopAfter = 6;  // two complete rounds of three

  std::vector<std::unique_ptr<IRoutine>> routines;
  for (const char* name : {"A", "B", "C"}) {
    routines.push_back(std::make_unique<StubRoutine>(name, trace, std::vector<RunOutcome> {}, kProgressiveBacklog));
  }

  RoutinesConfig config;  // the default 900s ceiling leaves ample budget for both rounds
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A", "B", "C", "B", "C", "A"}), trace.calls);
  EXPECT_EQ((std::vector<uint64_t> {1, 1, 1, 2, 2, 2}), trace.rounds);
}

}  // namespace cta::maintd
