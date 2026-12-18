/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "catalogue/schema/CatalogueSchema.hpp"
#include "rdbms/Login.hpp"

#include <string>
#include <vector>

namespace cta::catalogue {

class SchemaSqlStatementsReader {
public:
  SchemaSqlStatementsReader() = default;

  explicit SchemaSqlStatementsReader(const cta::rdbms::Login::DbType dbType) : m_dbType(dbType) {}

  SchemaSqlStatementsReader(const SchemaSqlStatementsReader& orig) = default;
  virtual ~SchemaSqlStatementsReader() = default;
  virtual std::vector<std::string> getStatements();

protected:
  cta::rdbms::Login::DbType m_dbType;

  /** Split the schema into nonempty SQL statements, retaining each terminating semicolon. */
  std::vector<std::string> getAllStatementsFromSchema(const std::string& schema) const;
  std::string getDatabaseType() const;
};

/** Read the embedded SQL for a specific catalogue version and database type. */
class MapSqlStatementsReader final : public SchemaSqlStatementsReader {
public:
  MapSqlStatementsReader(const cta::rdbms::Login::DbType dbType, const std::string& catalogueVersion)
      : SchemaSqlStatementsReader(dbType),
        m_catalogueVersion(catalogueVersion) {}

  std::vector<std::string> getStatements() override;

private:
  std::string m_catalogueVersion;
};

class CppSchemaStatementsReader : public SchemaSqlStatementsReader {
public:
  explicit CppSchemaStatementsReader(const cta::catalogue::CatalogueSchema& schema);
  std::vector<std::string> getStatements() final;

private:
  const cta::catalogue::CatalogueSchema m_schema;
};

}  // namespace cta::catalogue
