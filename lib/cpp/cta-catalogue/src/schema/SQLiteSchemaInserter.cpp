/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "catalogue/schema/SQLiteSchemaInserter.hpp"

#include "catalogue/schema/DbToSQLiteStatementTransformer.hpp"
#include "common/utils/utils.hpp"

namespace cta::catalogue {

SQLiteSchemaInserter::SQLiteSchemaInserter(rdbms::Conn& sqliteConn) : m_sqliteCatalogueConn(sqliteConn) {}

void SQLiteSchemaInserter::insert(std::string_view sql) {
  for (auto end = sql.find(';'); end != std::string_view::npos; end = sql.find(';')) {
    auto statement = utils::trimString(sql.substr(0, end));
    sql.remove_prefix(end + 1);
    if (statement.empty()) {
      continue;
    }
    statement += ';';
    const auto translated = DbToSQLiteStatementTransformerFactory::create(statement)->transform();
    if (!translated.empty()) {
      m_sqliteCatalogueConn.createStmt(translated).executeNonQuery();
    }
  }
}

}  // namespace cta::catalogue
