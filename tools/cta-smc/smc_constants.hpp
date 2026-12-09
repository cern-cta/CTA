/*
 * SPDX-FileCopyrightText: 1998 CERN
 * SPDX-FileCopyrightText: 2001 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "lib/cpp/cta-rmc/smc_constants.hpp"

enum SMCExitCode {
  USERR = 1,   //!< user error
  SYERR = 2,   //!< system error
  CONFERR = 4  //!< configuration error
};

// Command-line validation messages.
#define SR001 "SR001 - drive ordinal must be a non negative integer\n"
#define SR002 "SR002 - option -%c and -%c are mutually exclusive\n"
#define SR003 "SR003 - invalid query type %c\n"
#define SR004 "SR004 - vid %s must be at most 6 characters long\n"
#define SR006 "SR006 - drive ordinal is mandatory for demount operations\n"
#define SR007 "SR007 - drive ordinal and vid are mandatory for mount operations\n"
#define SR008 "SR008 - invalid device ordinal (must be < %d)\n"
#define SR010 "SR010 - number of elements must be a positive integer\n"
#define SR011 "SR011 - vid is mandatory for export operations\n"
#define SR016 "SR016 - invalid slot address (must be < %d)\n"
