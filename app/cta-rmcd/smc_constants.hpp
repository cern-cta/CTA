/*
 * SPDX-FileCopyrightText: 1998 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "lib/cpp/cta-rmc/smc_constants.hpp"

// Media-changer operation messages.
#define SR005 "SR005 - loader must be specified\n"
#define SR009 "SR009 - vid mismatch: %s on request, %s on drive\n"
#define SR013 "SR013 - export slots are full\n"
#define SR014 "SR014 - slot ordinal must be a non negative integer\n"
#define SR015 "SR015 - storage cells are full\n"
#define SR017 "SR017 - %s %s failed : %s\n"
#define SR018 "SR018 - %s of %s on drive %d failed : %s\n"
#define SR019 "SR019 - %s : %s error : %s\n"
#define SR020 "SR020 - %s failed : %s\n"
#define SR021 "SR021 - specify source slot and target slot\n"
