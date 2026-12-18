/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "StatisticsServiceFactory.hpp"

#include "DatabaseStatisticsServiceFactory.hpp"

namespace cta::statistics {

std::unique_ptr<StatisticsService> StatisticsServiceFactory::create(cta::rdbms::Conn* connection,
                                                                    cta::rdbms::Login::DbType dbType) {
  return DatabaseStatisticsServiceFactory::create(connection, dbType);
}

}  // namespace cta::statistics
