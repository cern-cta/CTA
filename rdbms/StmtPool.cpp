/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "rdbms/StmtPool.hpp"

#include "common/exception/Exception.hpp"
#include "common/process/threading/MutexLocker.hpp"
#include "rdbms/wrapper/ConnWrapper.hpp"

namespace cta::rdbms {

//------------------------------------------------------------------------------
// getStmt
//------------------------------------------------------------------------------
Stmt StmtPool::getStmt(wrapper::ConnWrapper& conn, const std::string& sql) {
  threading::MutexLocker locker(m_stmtsMutex);

  auto itor = m_stmts.find(sql);

  // If there is no prepared statement in the cache
  if (itor == m_stmts.end()) {
    auto stmt = conn.createStmt(sql);
    return Stmt(std::move(stmt), *this);
  } else {
    auto& stmtList = itor->second;
    if (stmtList.empty()) {
      throw exception::Exception("Unexpected empty list of cached statements");
    }
    auto stmt = std::move(stmtList.back());
    stmtList.pop_back();
    m_nbStmts--;

    // If there are no more cached prepared statements then remove the empty list from the cache
    if (stmtList.empty()) {
      m_stmts.erase(itor);
    }

    return Stmt(std::move(stmt), *this);
  }
}

//------------------------------------------------------------------------------
// getNbStmts
//------------------------------------------------------------------------------
uint64_t StmtPool::getNbStmts() const {
  threading::MutexLocker locker(m_stmtsMutex);
  return m_nbStmts;
}

//------------------------------------------------------------------------------
// returnStmt
//------------------------------------------------------------------------------
void StmtPool::returnStmt(std::unique_ptr<wrapper::StmtWrapper> stmt) {
  threading::MutexLocker locker(m_stmtsMutex);

  // Keep the cache, and with it the connection's server-side prepared statements, bounded: a
  // caller that generates a different SQL text per call would otherwise grow it one entry per
  // call for the lifetime of the pooled connection. See MAX_NB_CACHED_STMTS for why a full flush.
  if (m_nbStmts >= MAX_NB_CACHED_STMTS) {
    m_stmts.clear();
    m_nbStmts = 0;
  }

  stmt->clear();

  m_stmts[stmt->getSql()].emplace_back(std::move(stmt));
  m_nbStmts++;
}

//------------------------------------------------------------------------------
// clear
//------------------------------------------------------------------------------
void StmtPool::clear() {
  threading::MutexLocker locker(m_stmtsMutex);
  m_stmts.clear();
  m_nbStmts = 0;
}

}  // namespace cta::rdbms
