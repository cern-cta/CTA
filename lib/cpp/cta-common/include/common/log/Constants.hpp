/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <string>

namespace cta::log {

const int CRITICAL = 2;  // critical conditions
const int ERROR = 3;     // error conditions
const int WARNING = 4;   // warning conditions
const int INFO = 6;      // informational
const int DEBUG = 7;     // debug-level messages

}  // namespace cta::log
