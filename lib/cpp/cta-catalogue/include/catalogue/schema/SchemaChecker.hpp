/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "catalogue/schema/DatabaseMetadataGetter.hpp"
#include "catalogue/schema/SchemaCheckerResult.hpp"

#include <iosfwd>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace cta::catalogue {

/** Compare a database with the expected schema and report configuration and upgrade issues. */
class SchemaChecker {
public:
  SchemaChecker(const std::string& databaseToCheckName, rdbms::Login::DbType dbType, cta::rdbms::Conn& conn);

  virtual ~SchemaChecker() = default;

  std::string getCatalogueVersion() const;

  /** Compare the connected database with the supplied schema SQL using an in-memory SQLite database. */
  SchemaCheckerResult displayingCompareSchema(std::string_view sql, std::ostream& out, std::ostream& err);

  /**
   * Checks if the catalogue database contains PARALLEL tables
   * It will display a warning with the table name if this is the case
   * @return a SchemaCheckerResult containing the warnings
   */
  SchemaCheckerResult warnParallelTables();

  /**
   * Checks if the catalogue database schema is upgrading or not
   * @return a SchemaCheckerResult containing the warnings
   */
  SchemaCheckerResult warnSchemaUpgrading();

  /**
   * Checks if the table tableName contains the columns whose names are in the columnNames list
   * @param tableName the tableName to check
   * @param columnNames the columnName the tableName is supposed to have
   * @return a SchemaCheckerResult containing the errors
   */
  SchemaCheckerResult checkTableContainsColumns(const std::string& tableName,
                                                const std::vector<std::string>& columnNames);

  /**
   * Checks if there are stored procedures in the database.
   * @return a SchemaCheckerResult containing warnings if there are stored procedures.
   */
  SchemaCheckerResult warnProcedures();

  /**
   * Checks if there are synonyms in the database.
   * @return a SchemaCheckerResult containing warnings if there are synonyms
   */
  SchemaCheckerResult warnSynonyms();

  /**
   * Checks if there are types in the database
   * @return a SchemaCheckerResult containing warnings if there are types in the database
   */
  SchemaCheckerResult warnTypes();

  /**
   * Checks if there are error logging tables in the database
   * @return a SchemaCheckerResult containing warnings if there are error logging tables in the database
   */
  SchemaCheckerResult warnErrorLoggingTables();

  /**
   * Checks that all foreign key constraints have an index on both sides of the constraint
   * @return a SchemaCheckerResult containing warnings if there are missing indexes
   */
  SchemaCheckerResult warnMissingIndexes();

private:
  const std::string m_databaseToCheckName;
  std::unique_ptr<DatabaseMetadataGetter> m_databaseMetadataGetter;
};

}  // namespace cta::catalogue
