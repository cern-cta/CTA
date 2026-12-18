/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "rdbms/Conn.hpp"

#include <string_view>

namespace cta::catalogue {

/** Populate the SQLite database used as the reference for schema comparisons. */
class SQLiteSchemaInserter {
public:
  explicit SQLiteSchemaInserter(rdbms::Conn& sqliteConn);

  /** Translate and execute semicolon-terminated catalogue statements. */
  void insert(std::string_view sql);

private:
  rdbms::Conn& m_sqliteCatalogueConn;
};

}  // namespace cta::catalogue
