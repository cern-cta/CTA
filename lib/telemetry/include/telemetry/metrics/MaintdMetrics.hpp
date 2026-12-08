/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#pragma once

#include <opentelemetry/metrics/meter.h>
#include <opentelemetry/metrics/provider.h>

namespace cta::telemetry::metrics {

/**
 * Duration to execute a routine of the given type.
 */
extern std::unique_ptr<opentelemetry::metrics::Histogram<uint64_t>> ctaMaintdRoutineDuration;

/**
 * Number of routine batches executed by the maintenance runner, by routine and outcome
 * (progress | idle | deferred | exception).
 */
extern std::unique_ptr<opentelemetry::metrics::Counter<uint64_t>> ctaMaintdRoutineRunCount;

/**
 * Number of maintenance cycles that ended with backlog remaining and started the next cycle
 * without sleeping.
 */
extern std::unique_ptr<opentelemetry::metrics::Counter<uint64_t>> ctaMaintdCycleBacklogCount;

}  // namespace cta::telemetry::metrics
