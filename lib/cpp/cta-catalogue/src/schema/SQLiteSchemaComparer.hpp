/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#pragma once

#include "catalogue/schema/DatabaseMetadataGetter.hpp"
#include "catalogue/schema/SchemaCheckerResult.hpp"
#include "rdbms/ConnPool.hpp"

#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

namespace cta::catalogue {

/** Compare the live catalogue with the expected schema loaded into SQLite. */
class SQLiteSchemaComparer {
public:
  SQLiteSchemaComparer(const std::string& databaseToCheckName,
                       DatabaseMetadataGetter& catalogueMetadataGetter,
                       std::string_view sql);

  SchemaCheckerResult compareIndexes();
  SchemaCheckerResult compareTables();

private:
  enum Level { Warn, Error };

  using Items = std::vector<std::string>;
  using LoggedItems = std::tuple<Items, Level>;
  SchemaCheckerResult
  compareItems(const std::string& itemType, const LoggedItems& fromDatabase, const LoggedItems& fromSQLite) const;
  using TableColumns = std::map<std::string, std::map<std::string, std::string, std::less<>>, std::less<>>;
  SchemaCheckerResult compareTableColumns(const TableColumns& schema1TableColumns,
                                          const std::string& schema1Type,
                                          const TableColumns& schema2TableColumns,
                                          const std::string& schema2Type) const;

  const std::string m_databaseToCheckName;
  DatabaseMetadataGetter& m_databaseMetadataGetter;
  std::unique_ptr<rdbms::ConnPool> m_sqliteConnPool;
  rdbms::Conn m_sqliteConn;
  std::unique_ptr<SchemaMetadataGetter> m_schemaMetadataGetter;
};

}  // namespace cta::catalogue
