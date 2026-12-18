/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "StatisticsSaveCmd.hpp"

#include "StatisticsServiceFactory.hpp"
#include "catalogue/schema/SchemaChecker.hpp"
#include "rdbms/ConnPool.hpp"

#include <cstdlib>
#include <ostream>

namespace cta::statistics {

//------------------------------------------------------------------------------
// exceptionThrowingMain
//------------------------------------------------------------------------------
int StatisticsSaveCmd::exceptionThrowingMain(const int argc, char* const* const argv) {
  const StatisticsSaveCmdLineArgs cmdLineArgs(argc, argv);

  if (cmdLineArgs.help) {
    printUsage(m_out);
    return 0;
  }

  verifyCmdLineArgs(cmdLineArgs);

  const uint64_t maxNbConns = 1;

  auto loginCatalogue = rdbms::Login::parseFile(cmdLineArgs.catalogueDbConfigPath);
  rdbms::ConnPool catalogueConnPool(loginCatalogue, maxNbConns);
  auto catalogueConn = catalogueConnPool.getConn();

  checkCatalogueSchema(&catalogueConn, loginCatalogue.dbType);

  const auto service = StatisticsServiceFactory::create(&catalogueConn, loginCatalogue.dbType);
  const auto statistics = service->getStatistics();
  if (!(m_out << *statistics << std::flush)) {
    throw cta::exception::Exception("Failed to write catalogue statistics to standard output.");
  }
  return EXIT_SUCCESS;
}

//------------------------------------------------------------------------------
// printUsage
//------------------------------------------------------------------------------
void StatisticsSaveCmd::printUsage(std::ostream& os) {
  StatisticsSaveCmdLineArgs::printUsage(os);
}

void StatisticsSaveCmd::verifyCmdLineArgs(const StatisticsSaveCmdLineArgs& cmdLineArgs) const {
  if (cmdLineArgs.catalogueDbConfigPath.empty()) {
    throw cta::exception::Exception("Provide the catalogue database connection file with --catalogueconf.");
  }
}

void StatisticsSaveCmd::checkCatalogueSchema(cta::rdbms::Conn* catalogueConn, cta::rdbms::Login::DbType dbType) const {
  // Check that the catalogue contains the table TAPE with the columns we need
  catalogue::SchemaChecker catalogueChecker("catalogue", dbType, *catalogueConn);

  catalogue::SchemaCheckerResult result = catalogueChecker.checkTableContainsColumns("TAPE",
                                                                                     {"NB_MASTER_FILES",
                                                                                      "MASTER_DATA_IN_BYTES",
                                                                                      "NB_COPY_NB_1",
                                                                                      "COPY_NB_1_IN_BYTES",
                                                                                      "NB_COPY_NB_GT_1",
                                                                                      "COPY_NB_GT_1_IN_BYTES",
                                                                                      "DIRTY"});
  result += catalogueChecker.checkTableContainsColumns("TAPE_POOL", {"VIRTUAL_ORGANIZATION_ID"});

  if (result.getStatus() == catalogue::SchemaCheckerResult::Status::FAILED) {
    result.displayErrors(m_err);
    throw cta::exception::Exception("Catalogue schema checking failed.");
  }
}

}  // namespace cta::statistics
