/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "VerifySchemaCmd.hpp"

#include "VerifySchemaCmdLineArgs.hpp"
#include "catalogue/schema/SchemaChecker.hpp"
#include "common/exception/Exception.hpp"
#include "embedded-catalogue-schema/CatalogueSchemaSql.hpp"
#include "rdbms/ConnPool.hpp"

#include <algorithm>
#include <iostream>
#include <string_view>

namespace cta::catalogue {

namespace {

std::string_view schemaDatabase(rdbms::Login::DbType database) {
  switch (database) {
    case rdbms::Login::DBTYPE_IN_MEMORY:
    case rdbms::Login::DBTYPE_SQLITE:
      return "sqlite";
    case rdbms::Login::DBTYPE_POSTGRESQL:
      return "postgres";
    case rdbms::Login::DBTYPE_ORACLE:
      return "oracle";
    case rdbms::Login::DBTYPE_NONE:
      throw exception::Exception("The database type should not be DBTYPE_NONE");
  }
  throw exception::Exception("Unknown database type: value=" + std::to_string(database));
}

}  // namespace

//------------------------------------------------------------------------------
// constructor
//------------------------------------------------------------------------------
VerifySchemaCmd::VerifySchemaCmd(std::istream& inStream, std::ostream& outStream, std::ostream& errStream)
    : CmdLineTool(inStream, outStream, errStream) {}

//------------------------------------------------------------------------------
// exceptionThrowingMain
//------------------------------------------------------------------------------
int VerifySchemaCmd::exceptionThrowingMain(const int argc, char* const* const argv) {
  const VerifySchemaCmdLineArgs cmdLineArgs(argc, argv);

  if (cmdLineArgs.help) {
    printUsage(m_out);
    return 0;
  }

  auto login = rdbms::Login::parseFile(cmdLineArgs.dbConfigPath);
  const uint64_t maxNbConns = 1;
  rdbms::ConnPool connPool(login, maxNbConns);
  auto conn = connPool.getConn();

  if (!tableExists("CTA_CATALOGUE", conn)) {
    std::cerr << "Cannot verify the database schema because the CTA_CATALOGUE table does not exist" << std::endl;
    return 1;
  }

  SchemaChecker schemaChecker("catalogue", login.dbType, conn);
  const auto version = schemaChecker.getCatalogueVersion();
  std::cout << "Schema version : " << version << std::endl;
  const auto* sql = CatalogueSchemaSql::find(version, schemaDatabase(login.dbType));
  if (!sql) {
    throw exception::Exception("No schema has been found for version number " + version);
  }

  SchemaCheckerResult result = schemaChecker.displayingCompareSchema(*sql, std::cout, std::cerr);
  result += schemaChecker.warnParallelTables();
  result += schemaChecker.warnSchemaUpgrading();
  result += schemaChecker.warnProcedures();
  result += schemaChecker.warnSynonyms();
  result += schemaChecker.warnTypes();
  result += schemaChecker.warnErrorLoggingTables();
  result += schemaChecker.warnMissingIndexes();
  result.displayWarnings(std::cout);
  if (result.getStatus() == SchemaCheckerResult::Status::FAILED && isUpgrading(&conn)) {
    return 2;
  }
  if (result.getStatus() == SchemaCheckerResult::Status::FAILED) {
    return 1;
  }
  return 0;
}

//------------------------------------------------------------------------------
// tableExists
//------------------------------------------------------------------------------
bool VerifySchemaCmd::tableExists(const std::string& tableName, const rdbms::Conn& conn) const {
  const auto names = conn.getTableNames();
  return std::any_of(names.begin(), names.end(), [&](const auto& name) { return tableName == name; });
}

//------------------------------------------------------------------------------
// printUsage
//------------------------------------------------------------------------------
void VerifySchemaCmd::printUsage(std::ostream& os) {
  VerifySchemaCmdLineArgs::printUsage(os);
}

bool VerifySchemaCmd::isUpgrading(rdbms::Conn* conn) const {
  const char* const sql = R"SQL(
    SELECT
      CTA_CATALOGUE.STATUS AS STATUS
    FROM
      CTA_CATALOGUE
  )SQL";

  auto stmt = conn->createStmt(sql);
  auto rset = stmt.executeQuery();

  if (!rset.next()) {
    throw exception::Exception("CTA_CATALOGUE does not contain any STATUS");
  }
  return rset.columnString("STATUS") == "UPGRADING";
}

}  // namespace cta::catalogue
