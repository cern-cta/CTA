/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#pragma once

#include <opentelemetry/metrics/meter.h>
#include <opentelemetry/metrics/provider.h>

namespace cta::telemetry::metrics {

/**
 * Duration of one routine execution, by routine and outcome (idle | done | more_work | exception).
 * Recorded for thrown executions too, so the histogram count doubles as the complete run count,
 * and runs with outcome more_work are the cycles the runner works backlog off without sleeping.
 */
extern std::unique_ptr<opentelemetry::metrics::Histogram<uint64_t>> ctaMaintdRoutineDuration;

}  // namespace cta::telemetry::metrics
