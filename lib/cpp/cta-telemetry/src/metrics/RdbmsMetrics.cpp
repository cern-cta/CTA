/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#include "telemetry/metrics/RdbmsMetrics.hpp"

#include "common/semconv/Meter.hpp"
#include "common/semconv/Metrics.hpp"
#include "cta/version.hpp"
#include "telemetry/metrics/InstrumentRegistry.hpp"
#include "telemetry/metrics/MetricsUtils.hpp"

#include <opentelemetry/metrics/provider.h>

namespace cta::telemetry::metrics {

std::unique_ptr<opentelemetry::metrics::Histogram<uint64_t>> dbClientOperationDuration;
std::unique_ptr<opentelemetry::metrics::Histogram<uint64_t>> dbClientResponseReturnedRows;
std::unique_ptr<opentelemetry::metrics::UpDownCounter<int64_t>> dbClientConnectionCount;

}  // namespace cta::telemetry::metrics

namespace {
void initInstruments() {
  auto meter = cta::telemetry::metrics::getMeter(cta::semconv::meter::kCtaRdbms, CTA_VERSION);

  cta::telemetry::metrics::dbClientOperationDuration =
    meter->CreateUInt64Histogram(cta::semconv::metrics::kMetricDbClientOperationDuration,
                                 cta::semconv::metrics::descrDbClientOperationDuration,
                                 cta::semconv::metrics::unitDbClientOperationDuration);

  cta::telemetry::metrics::dbClientResponseReturnedRows =
    meter->CreateUInt64Histogram(cta::semconv::metrics::kMetricDbClientResponseReturnedRows,
                                 cta::semconv::metrics::descrDbClientResponseReturnedRows,
                                 cta::semconv::metrics::unitDbClientResponseReturnedRows);

  cta::telemetry::metrics::dbClientConnectionCount =
    meter->CreateInt64UpDownCounter(cta::semconv::metrics::kMetricDbClientConnectionCount,
                                    cta::semconv::metrics::descrDbClientConnectionCount,
                                    cta::semconv::metrics::unitDbClientConnectionCount);
}

// Register and run this init function at start time
const auto _ = cta::telemetry::metrics::InstrumentRegistrar(initInstruments);
}  // namespace
