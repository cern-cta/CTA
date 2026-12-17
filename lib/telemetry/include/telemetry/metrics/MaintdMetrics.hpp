/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#pragma once

#include <opentelemetry/metrics/meter.h>
#include <opentelemetry/metrics/provider.h>

namespace cta::telemetry::metrics {

/**
 * Duration of one routine execution, by routine. An execution that threw is recorded too, carrying
 * error.type, so the histogram count doubles as the complete run count. How much work one execution
 * does is the routine's own business, so a long duration means a routine drained a backlog, not that
 * the runner changed pace.
 */
extern std::unique_ptr<opentelemetry::metrics::Histogram<uint64_t>> ctaMaintdRoutineDuration;

}  // namespace cta::telemetry::metrics
