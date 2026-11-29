/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "RoutineRunner.hpp"

#include "IRoutine.hpp"
#include "MaintdConfig.hpp"
#include "common/log/DummyLogger.hpp"
#include "common/log/LogContext.hpp"

#include <algorithm>
#include <gtest/gtest.h>
#include <memory>
#include <string>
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
};

// Minimal routine whose per-batch outcome is scripted, so the runner's drain loop can be exercised
// with no scheduler or catalogue. Each call records its name and round; outcomes come from the
// script, then from afterScript once the script is exhausted.
class StubRoutine : public IRoutine {
public:
  StubRoutine(std::string name, DrainTrace& trace, std::vector<RoutineOutcome> script, RoutineOutcome afterScript)
      : m_name(std::move(name)),
        m_trace(trace),
        m_script(std::move(script)),
        m_afterScript(afterScript) {}

  std::string getName() const override { return m_name; }

  void execute() override { runBatch(0); }

  RoutineOutcome runBatch(uint64_t roundSeq) override {
    m_trace.calls.push_back(m_name);
    m_trace.rounds.push_back(roundSeq);
    const RoutineOutcome outcome = m_callIndex < m_script.size() ? m_script[m_callIndex] : m_afterScript;
    ++m_callIndex;
    ++m_trace.total;
    if (m_trace.stopAfter >= 0 && m_trace.total >= m_trace.stopAfter && m_trace.runner != nullptr) {
      m_trace.runner->stop();
    }
    return outcome;
  }

private:
  std::string m_name;
  DrainTrace& m_trace;
  std::vector<RoutineOutcome> m_script;
  RoutineOutcome m_afterScript;
  size_t m_callIndex = 0;
};

constexpr RoutineOutcome kProgressiveBacklog {true, true};
constexpr RoutineOutcome kDrained {false, false};

}  // namespace

// The drain runs each eligible routine one batch per round (round-robin), repeats a routine only
// while its last batch made committed progress on a full batch, and numbers rounds monotonically.
TEST(RoutineRunner, DrainsRoundRobinRepeatingOnlyProgressiveBacklog) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  DrainTrace trace;
  trace.stopAfter = 5;  // expected order A,B,A,B,A

  std::vector<std::unique_ptr<IRoutine>> routines;
  routines.push_back(
    std::make_unique<StubRoutine>("A",
                                  trace,
                                  std::vector<RoutineOutcome> {kProgressiveBacklog, kProgressiveBacklog},
                                  kDrained));
  routines.push_back(
    std::make_unique<StubRoutine>("B", trace, std::vector<RoutineOutcome> {kProgressiveBacklog}, kDrained));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ((std::vector<std::string> {"A", "B", "A", "B", "A"}), trace.calls);
  EXPECT_EQ((std::vector<uint64_t> {1, 1, 2, 2, 3}), trace.rounds);
}

// A batch that reports no backlog, or progress without a full batch, is not given another turn this
// cycle even while a sibling routine keeps the drain going.
TEST(RoutineRunner, DoesNotRepeatABatchWithoutProgressiveBacklog) {
  cta::log::DummyLogger dl("dummy", "RoutineRunnerTest");
  cta::log::LogContext lc(dl);

  // Full batch but no committed progress, and committed progress but a short batch: neither repeats.
  for (const RoutineOutcome single : {
         RoutineOutcome {false, true },
         RoutineOutcome {true,  false}
  }) {
    DrainTrace trace;
    trace.stopAfter = 4;  // X once, then S three times keeps the drain alive across three rounds

    std::vector<std::unique_ptr<IRoutine>> routines;
    routines.push_back(std::make_unique<StubRoutine>("X", trace, std::vector<RoutineOutcome> {}, single));
    routines.push_back(
      std::make_unique<StubRoutine>("S",
                                    trace,
                                    std::vector<RoutineOutcome> {kProgressiveBacklog, kProgressiveBacklog},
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
  routines.push_back(std::make_unique<StubRoutine>("A", trace, std::vector<RoutineOutcome> {}, kProgressiveBacklog));

  RoutinesConfig config;
  RoutineRunner runner(config, std::move(routines));
  trace.runner = &runner;
  runner.run(lc);

  EXPECT_EQ(1u, trace.calls.size());
}

}  // namespace cta::maintd
