/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "StatisticsService.hpp"
#include "rdbms/Conn.hpp"
#include "rdbms/Login.hpp"

#include <memory>

namespace cta::statistics {

/// Create a statistics service for the catalogue database.
class StatisticsServiceFactory {
public:
  static std::unique_ptr<StatisticsService> create(cta::rdbms::Conn* connection, cta::rdbms::Login::DbType dbType);
};

}  // namespace cta::statistics
