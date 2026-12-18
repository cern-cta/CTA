/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "catalogue/schema/SQLiteSchemaComparer.hpp"

#include "catalogue/schema/SQLiteSchemaInserter.hpp"

#include <algorithm>
#include <functional>

namespace cta::catalogue {

SQLiteSchemaComparer::SQLiteSchemaComparer(const std::string& databaseToCheckName,
                                           DatabaseMetadataGetter& catalogueMetadataGetter,
                                           std::string_view sql)
    : m_databaseToCheckName(databaseToCheckName),
      m_databaseMetadataGetter(catalogueMetadataGetter),
      m_sqliteConnPool(std::make_unique<rdbms::ConnPool>(rdbms::Login::parseString("in_memory"), 1)),
      m_sqliteConn(m_sqliteConnPool->getConn()),
      m_schemaMetadataGetter(
        std::make_unique<SchemaMetadataGetter>(std::make_unique<SQLiteDatabaseMetadataGetter>(m_sqliteConn),
                                               catalogueMetadataGetter.getDbType())) {
  SQLiteSchemaInserter(m_sqliteConn).insert(sql);
}

SchemaCheckerResult SQLiteSchemaComparer::compareIndexes() {
  const Items catalogueIndexes = m_databaseMetadataGetter.getIndexNames();
  const Items schemaIndexes = m_schemaMetadataGetter->getIndexNames();
  return compareItems("INDEX",
                      std::make_tuple(catalogueIndexes, Level::Warn),
                      std::make_tuple(schemaIndexes, Level::Error));
}

SchemaCheckerResult SQLiteSchemaComparer::compareItems(const std::string& itemType,
                                                       const LoggedItems& fromDatabase,
                                                       const LoggedItems& fromSQLite) const {
  SchemaCheckerResult result;
  const auto& [itemsFromDatabase, logFromDataBase] = fromDatabase;
  const auto& [itemsFromSQLite, logFromSQLite] = fromSQLite;

  auto findMismatchs =
    [&result,
     &itemType](const Items& items, const Items& itemsToCompare, const std::string& message, const Level& logLevel) {
      std::function<void(const std::string&)> addResult;
      if (logLevel == Level::Error) {
        addResult = [&result](const std::string& msg) { result.addError(msg); };
      }
      if (logLevel == Level::Warn) {
        addResult = [&result](const std::string& msg) { result.addWarning(msg); };
      }
      for (auto& item : items) {
        if (std::find(itemsToCompare.begin(), itemsToCompare.end(), item) == itemsToCompare.end()) {
          addResult(itemType + " " + item + message);
        }
      }
    };

  std::string logMsg = " is missing in the schema but defined in the " + m_databaseToCheckName + " database.";
  findMismatchs(itemsFromDatabase, itemsFromSQLite, logMsg, logFromDataBase);
  logMsg = " is missing in the " + m_databaseToCheckName + " database but is defined in the schema.";
  findMismatchs(itemsFromSQLite, itemsFromDatabase, logMsg, logFromSQLite);

  return result;
}

SchemaCheckerResult SQLiteSchemaComparer::compareTables() {
  SchemaCheckerResult result;
  TableColumns databaseTableColumns;
  TableColumns schemaTableColumns;
  std::map<std::string, Items, std::less<>> databaseTableConstraints;

  for (const auto& table : m_databaseMetadataGetter.getTableNames()) {
    databaseTableColumns[table] = m_databaseMetadataGetter.getColumns(table);
    databaseTableConstraints[table] = m_databaseMetadataGetter.getConstraintNames(table);
  }

  for (const auto& table : m_schemaMetadataGetter->getTableNames()) {
    schemaTableColumns[table] = m_schemaMetadataGetter->getColumns(table);
    result += compareItems("IN TABLE " + table + ", CONSTRAINT",
                           {databaseTableConstraints[table], Level::Error},
                           {m_schemaMetadataGetter->getConstraintNames(table), Level::Error});
  }

  result +=
    compareTableColumns(databaseTableColumns, m_databaseToCheckName + " database", schemaTableColumns, "schema");
  result +=
    compareTableColumns(schemaTableColumns, "schema", databaseTableColumns, m_databaseToCheckName + " database");

  return result;
}

SchemaCheckerResult SQLiteSchemaComparer::compareTableColumns(const TableColumns& schema1TableColumns,
                                                              const std::string& schema1Type,
                                                              const TableColumns& schema2TableColumns,
                                                              const std::string& schema2Type) const {
  SchemaCheckerResult result;
  for (auto& [schema1TableName, mapSchema1ColumnType] : schema1TableColumns) {
    //For each firstSchema table, get the corresponding secondSchema table
    //If it does not exist, add a difference and go ahead
    //otherwise, get the columns/types of the table from the firstSchema and do the comparison
    //against the columns/types of the same table from the secondSchema
    try {
      std::map<std::string, std::string, std::less<>> mapSchema2ColumnType = schema2TableColumns.at(schema1TableName);
      for (const auto& [schema1ColumnName, schema1ColumnType] : mapSchema1ColumnType) {
        try {
          std::string schemaColumnType = mapSchema2ColumnType.at(schema1ColumnName);
          if (schema1ColumnType != schemaColumnType) {
            result.addError("TABLE " + schema1TableName + " from " + schema1Type + " has a column named "
                            + schema1ColumnName + " that has a type " + schema1ColumnType
                            + " that does not match the column type from the " + schema2Type + " (" + schemaColumnType
                            + ")");
          }
        } catch (const std::out_of_range&) {
          result.addError("TABLE " + schema1TableName + " from " + schema1Type + " has a column named "
                          + schema1ColumnName + " that is missing in the " + schema2Type + ".");
        }
      }
    } catch (const std::out_of_range&) {
      result.addError("TABLE " + schema1TableName + " is missing in the " + schema2Type + " but is defined in the "
                      + schema1Type + ".");
    }
  }
  return result;
}

}  // namespace cta::catalogue
