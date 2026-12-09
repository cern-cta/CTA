/*
 * SPDX-FileCopyrightText: 2001 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "lib/cpp/cta-rmc/marshall.hpp"
#include "lib/cpp/cta-rmc/rmc_constants.hpp"

// Server polling, request timeout and logging limits.
constexpr int RMC_CHECKI = 5;
constexpr int RMC_TIMEOUT = 5;
constexpr int RMC_LOGBUFSZ = 1024;

#define REQ_DATA_SIZE (RMC_REQBUFSZ - 3 * LONGSIZE)  //!< Size of buffer pointed to by rqst_context.req_data

// Server diagnostics.
constexpr const char* RMC01 = "RMC01 - robot parameter is mandatory\n";
constexpr const char* RMC03 = "RMC03 - illegal function %d\n";
constexpr const char* RMC04 = "RMC04 - error getting request, netread = %d\n";
constexpr const char* RMC05 = "RMC05 - cannot allocate enough memory\n";
constexpr const char* RMC06 = "RMC06 - invalid value for %s\n";
constexpr const char* RMC46 = "RMC46 - request too large (max. %d)\n";
constexpr const char* RMC92 = "RMC92 - %s request by %d,%d from %s\n";
constexpr const char* RMC98 = "RMC98 - %s\n";
