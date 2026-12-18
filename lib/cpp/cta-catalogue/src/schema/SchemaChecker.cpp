/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "catalogue/schema/SchemaChecker.hpp"

#include "catalogue/schema/SQLiteSchemaComparer.hpp"

namespace cta::catalogue {

SchemaChecker::SchemaChecker(const std::string& databaseToCheckName,
                             rdbms::Login::DbType dbType,
                             cta::rdbms::Conn& conn)
    : m_databaseToCheckName(databaseToCheckName),
      m_databaseMetadataGetter(DatabaseMetadataGetterFactory::create(dbType, conn)) {}

std::string SchemaChecker::getCatalogueVersion() const {
  return m_databaseMetadataGetter->getCatalogueVersion().getSchemaVersion<std::string>();
}

SchemaCheckerResult
SchemaChecker::displayingCompareSchema(std::string_view sql, std::ostream& stdOut, std::ostream& stdErr) {
  SQLiteSchemaComparer comparer(m_databaseToCheckName, *m_databaseMetadataGetter, sql);
  SchemaCheckerResult totalResult;
  stdOut << "Checking indexes..." << std::endl;
  SchemaCheckerResult resIndex = comparer.compareIndexes();
  totalResult += resIndex;
  resIndex.displayErrors(stdErr);
  stdOut << "  " << SchemaCheckerResult::statusToString(resIndex.getStatus()) << std::endl;
  stdOut << "Checking tables, columns and constraints..." << std::endl;
  SchemaCheckerResult resTables = comparer.compareTables();
  totalResult += resTables;
  resTables.displayErrors(stdErr);
  stdOut << "  " << SchemaCheckerResult::statusToString(resTables.getStatus()) << std::endl;
  stdOut << "Status of the checking : " << cta::catalogue::SchemaCheckerResult::statusToString(totalResult.getStatus())
         << std::endl;
  return totalResult;
}

SchemaCheckerResult SchemaChecker::warnParallelTables() {
  SchemaCheckerResult res;
  auto parallelTables = m_databaseMetadataGetter->getParallelTableNames();
  for (const auto& table : parallelTables) {
    std::string warning = "TABLE " + table + " is set as PARALLEL";
    res.addWarning(warning);
  }
  return res;
}

SchemaCheckerResult SchemaChecker::warnSchemaUpgrading() {
  SchemaCheckerResult res;

  if (SchemaVersion catalogueVersion = m_databaseMetadataGetter->getCatalogueVersion();
      catalogueVersion.getStatus<SchemaVersion::Status>() == SchemaVersion::Status::UPGRADING) {
    std::string warning = "The status of the schema is " + catalogueVersion.getStatus<std::string>()
                          + ", the future version is " + catalogueVersion.getSchemaVersionNext<std::string>();
    res.addWarning(warning);
  }
  return res;
}

SchemaCheckerResult SchemaChecker::checkTableContainsColumns(const std::string& tableName,
                                                             const std::vector<std::string>& columnNames) {
  std::map<std::string, std::string, std::less<>> mapColumnsTypes = m_databaseMetadataGetter->getColumns(tableName);
  SchemaCheckerResult res;
  if (mapColumnsTypes.empty()) {
    std::string error = "TABLE " + tableName + " does not exist.";
    res.addError(error);
    return res;
  }
  for (auto& columnName : columnNames) {
    if (!mapColumnsTypes.contains(columnName)) {
      std::string error = "TABLE " + tableName + " does not contain the column " + columnName + ".";
      res.addError(error);
    }
  }
  return res;
}

SchemaCheckerResult SchemaChecker::warnProcedures() {
  SchemaCheckerResult res;
  auto procedureNames = m_databaseMetadataGetter->getStoredProcedures();
  for (const auto& procedure : procedureNames) {
    std::string warning = "PROCEDURE " + procedure + " exists in the " + m_databaseToCheckName + " database";
    res.addWarning(warning);
  }
  return res;
}

SchemaCheckerResult SchemaChecker::warnSynonyms() {
  SchemaCheckerResult res;
  auto synonymsNames = m_databaseMetadataGetter->getSynonyms();
  for (const auto& synonym : synonymsNames) {
    std::string warning = "SYNONYM " + synonym + " exists in the " + m_databaseToCheckName + " database";
    res.addWarning(warning);
  }
  return res;
}

SchemaCheckerResult SchemaChecker::warnTypes() {
  SchemaCheckerResult res;
  auto typeNames = m_databaseMetadataGetter->getTypes();
  for (const auto& type : typeNames) {
    std::string warning = "TYPE " + type + " exists in the " + m_databaseToCheckName + " database";
    res.addWarning(warning);
  }
  return res;
}

SchemaCheckerResult SchemaChecker::warnErrorLoggingTables() {
  SchemaCheckerResult res;
  auto errorTables = m_databaseMetadataGetter->getErrorLoggingTables();
  for (const auto& errorTable : errorTables) {
    std::string warning = "Error logging table " + errorTable + " exists in the " + m_databaseToCheckName + " database";
    res.addWarning(warning);
  }
  return res;
}

SchemaCheckerResult SchemaChecker::warnMissingIndexes() {
  SchemaCheckerResult res;
  auto missingIndexes = m_databaseMetadataGetter->getMissingIndexes();
  for (auto& missingIndex : missingIndexes) {
    std::string warning = "Column " + missingIndex + " is part of a foreign key constraint but has no index";
    res.addWarning(warning);
  }
  return res;
}

}  // namespace cta::catalogue
