/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/process/threading/CondVar.hpp"
#include "common/process/threading/Mutex.hpp"
#include "rdbms/AutocommitMode.hpp"
#include "rdbms/Stmt.hpp"

#include <iostream>
#include <map>
#include <memory>
#include <stdint.h>
#include <vector>

namespace cta::rdbms {

namespace wrapper {
class ConnWrapper;
class StmtWrapper;
}  // namespace wrapper

/**
 * A pool of prepared database statements.
 */
class StmtPool {
public:
  /**
   * Takes a database statement from the pool if one is present else a new
   * statement will be prepared.
   *
   * @param conn The database connection to which the database statements
   * @param sql The SQL statement.
   * @return The prepared statement.
   */
  Stmt getStmt(wrapper::ConnWrapper& conn, const std::string& sql);

  /**
   * Returns the number of cached statements currently in the pool.
   *
   * @return The number of cached statements currently in the pool.
   */
  uint64_t getNbStmts() const;

  /**
   * Clears the pooll of prepared statements which includes destroying those
   * statements.
   */
  void clear();

  /**
   * Cap on the number of cached statements per pool (i.e. per connection), and therefore also on
   * the named server-side prepared statements a pooled connection accumulates.
   *
   * The cache is keyed by SQL text with no other eviction, so code that generates a DIFFERENT SQL
   * text per call (e.g. an inlined id list, as the PostgreSQL scheduler's batch paths do) adds one
   * never-reused entry per call: a client-side statement wrapper holding the SQL and parameter
   * buffers, plus the server-side prepared statement it names. On a long-lived pooled connection
   * that is an unbounded leak on both sides of the socket - in production it grew cta-maintd by
   * gigabytes over days until the OOM killer fired.
   *
   * When returning a statement would exceed the cap, the whole cache is cleared first. A destroyed
   * wrapper only QUEUES its server-side statement for deallocation - the connection releases the
   * queued names at its next safe point (see PostgresConn::deferDeallocateStmt()), because a flush
   * can fire while the connection is inside the caller's transaction or an async command, where an
   * inline DEALLOCATE would abort or interrupt it. A full flush rather than LRU because
   * the workloads are bimodal: fixed-SQL users (the catalogue, most scheduler statements) cache a
   * set far below the cap and never trigger it, while a unique-SQL-per-call path never re-uses an
   * entry whatever the eviction policy - the only cost of a flush is re-preparing the fixed set,
   * which is negligible at the cap's trigger frequency. Statements currently in use are not in the
   * pool and are unaffected.
   */
  static constexpr uint64_t MAX_NB_CACHED_STMTS = 512;

private:
  friend Stmt;

  /**
   * Returns the specified statement to the pool.
   *
   * @param stmt The database statement to be returned to the pool.
   */
  void returnStmt(std::unique_ptr<wrapper::StmtWrapper> stmt);

  /**
   * Mutex used to serialize access to the database statements within the pool.
   */
  mutable threading::Mutex m_stmtsMutex;

  /**
   * The cached database statements.
   *
   * Please note that for a single key there maybe more than one cached
   * statement, hence the map to vector of statements.
   */
  std::map<std::string, std::vector<std::unique_ptr<wrapper::StmtWrapper>>> m_stmts;

  /**
   * The total number of statements cached in m_stmts, maintained so the cap check and getNbStmts()
   * need no walk over the map.
   */
  uint64_t m_nbStmts = 0;

};  // class StmtPool

}  // namespace cta::rdbms
