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

/// Compare a database with the expected schema and report configuration and upgrade issues.
class SchemaChecker {
public:
  SchemaChecker(const std::string& databaseToCheckName, rdbms::Login::DbType dbType, cta::rdbms::Conn& conn);

  virtual ~SchemaChecker() = default;

  std::string getCatalogueVersion() const;

  /// Compare the connected database with the supplied schema SQL using an in-memory SQLite database.
  SchemaCheckerResult displayingCompareSchema(std::string_view sql, std::ostream& out, std::ostream& err);

  /// Warn about tables with parallel execution enabled.
  SchemaCheckerResult warnParallelTables();

  /// Warn if a schema upgrade is in progress.
  SchemaCheckerResult warnSchemaUpgrading();

  /// Report a missing table or any missing columns as errors.
  SchemaCheckerResult checkTableContainsColumns(const std::string& tableName,
                                                const std::vector<std::string>& columnNames);

  /// Warn about stored procedures in the catalogue.
  SchemaCheckerResult warnProcedures();

  /// Warn about synonyms in the catalogue.
  SchemaCheckerResult warnSynonyms();

  /// Warn about user-defined types in the catalogue.
  SchemaCheckerResult warnTypes();

  /// Warn about error logging tables in the catalogue.
  SchemaCheckerResult warnErrorLoggingTables();

  /// Warn about foreign key columns without an index.
  SchemaCheckerResult warnMissingIndexes();

private:
  const std::string m_databaseToCheckName;
  std::unique_ptr<DatabaseMetadataGetter> m_databaseMetadataGetter;
};

}  // namespace cta::catalogue
