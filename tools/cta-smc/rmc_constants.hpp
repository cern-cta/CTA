/*
 * SPDX-FileCopyrightText: 2001 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "lib/cpp/cta-rmc/rmc_constants.hpp"

// Delay between retryable client requests, in seconds.
constexpr int RMC_RETRYI = 60;

// Client connection diagnostics.
constexpr const char* RMC00 = "RMC00 - SCSI media changer server not available on %s\n";
constexpr const char* RMC09 = "RMC09 - fatal configuration error: %s %s\n";
