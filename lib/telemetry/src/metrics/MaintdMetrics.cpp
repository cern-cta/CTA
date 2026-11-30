/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#include "telemetry/metrics/MaintdMetrics.hpp"

#include "common/semconv/Meter.hpp"
#include "common/semconv/Metrics.hpp"
#include "telemetry/metrics/InstrumentRegistry.hpp"
#include "telemetry/metrics/MetricsUtils.hpp"
#include "version.hpp"

#include <opentelemetry/metrics/provider.h>

namespace cta::telemetry::metrics {
std::unique_ptr<opentelemetry::metrics::Histogram<uint64_t>> ctaMaintdRoutineDuration;
std::unique_ptr<opentelemetry::metrics::Counter<uint64_t>> ctaMaintdRoutineRunCount;
std::unique_ptr<opentelemetry::metrics::Counter<uint64_t>> ctaMaintdDrainBudgetReachedCount;
}  // namespace cta::telemetry::metrics

namespace {
void initInstruments() {
  auto meter = cta::telemetry::metrics::getMeter(cta::semconv::meter::kCtaMaintd, CTA_VERSION);

  cta::telemetry::metrics::ctaMaintdRoutineDuration =
    meter->CreateUInt64Histogram(cta::semconv::metrics::kMetricCtaMaintdRoutineDuration,
                                 cta::semconv::metrics::descrCtaMaintdRoutineDuration,
                                 cta::semconv::metrics::unitCtaMaintdRoutineDuration);

  cta::telemetry::metrics::ctaMaintdRoutineRunCount =
    meter->CreateUInt64Counter(cta::semconv::metrics::kMetricCtaMaintdRoutineRunCount,
                               cta::semconv::metrics::descrCtaMaintdRoutineRunCount,
                               cta::semconv::metrics::unitCtaMaintdRoutineRunCount);

  cta::telemetry::metrics::ctaMaintdDrainBudgetReachedCount =
    meter->CreateUInt64Counter(cta::semconv::metrics::kMetricCtaMaintdDrainBudgetReachedCount,
                               cta::semconv::metrics::descrCtaMaintdDrainBudgetReachedCount,
                               cta::semconv::metrics::unitCtaMaintdDrainBudgetReachedCount);
}

// Register and run this init function at start time
const auto _ = cta::telemetry::metrics::InstrumentRegistrar(initInstruments);

}  // namespace
