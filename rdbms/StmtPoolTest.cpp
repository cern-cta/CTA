/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/exception/Exception.hpp"
#include "rdbms/ConnPool.hpp"
#include "rdbms/wrapper/ConnFactoryFactory.hpp"

#include <gtest/gtest.h>
#include <sstream>

namespace unitTests {

class cta_rdbms_StmtPoolTest : public ::testing::Test {
protected:
  virtual void SetUp() {}

  virtual void TearDown() {}
};

TEST_F(cta_rdbms_StmtPoolTest, getStmt) {
  using namespace cta::rdbms;

  const Login login = Login::getInMemory();
  auto connFactory = wrapper::ConnFactoryFactory::create(login);
  auto conn = connFactory->create();
  const char* const sql = R"SQL(
    CREATE TABLE POOLED_STMT_TEST(ID INTEGER)
  )SQL";
  StmtPool pool;
  ASSERT_EQ(0, pool.getNbStmts());
  {
    auto stmt = pool.getStmt(*conn, sql);
    ASSERT_EQ(0, pool.getNbStmts());
  }
  ASSERT_EQ(1, pool.getNbStmts());
}

TEST_F(cta_rdbms_StmtPoolTest, cachingADistinctSqlTextPerCallStaysBounded) {
  using namespace cta::rdbms;

  const Login login = Login::getInMemory();
  auto connFactory = wrapper::ConnFactoryFactory::create(login);
  auto conn = connFactory->create();

  StmtPool pool;
  // One more distinct SQL text than the cap, the pattern of a caller that inlines values into its
  // SQL: without the cap every one of these stays cached (client wrapper plus server-side prepared
  // statement) for the life of the pooled connection. Returning the statement that crosses the cap
  // flushes the cache, so the count must drop back instead of exceeding the cap.
  for (uint64_t i = 0; i <= StmtPool::MAX_NB_CACHED_STMTS; i++) {
    const std::string sql = "CREATE TABLE POOLED_STMT_TEST_" + std::to_string(i) + "(ID INTEGER)";
    auto stmt = pool.getStmt(*conn, sql);
  }
  ASSERT_EQ(1, pool.getNbStmts());

  // A fixed-SQL caller below the cap is never flushed: the same text re-uses its cached statement.
  const char* const fixedSql = R"SQL(
    CREATE TABLE POOLED_STMT_TEST(ID INTEGER)
  )SQL";
  { auto stmt = pool.getStmt(*conn, fixedSql); }
  ASSERT_EQ(2, pool.getNbStmts());
  { auto stmt = pool.getStmt(*conn, fixedSql); }
  ASSERT_EQ(2, pool.getNbStmts());
}

TEST_F(cta_rdbms_StmtPoolTest, statementsInUseSurviveTheCapFlush) {
  using namespace cta::rdbms;

  const Login login = Login::getInMemory();
  auto connFactory = wrapper::ConnFactoryFactory::create(login);
  auto conn = connFactory->create();

  StmtPool pool;
  // A statement held OUT of the pool while churn triggers the flush: the flush must neither touch
  // it (it is not in the cache) nor break its later use and return. This is the production shape -
  // a transaction's statement is live while other connections' returns flush their pools.
  const char* const heldSql = R"SQL(
    CREATE TABLE POOLED_STMT_TEST_HELD(ID INTEGER)
  )SQL";
  {
    auto heldStmt = pool.getStmt(*conn, heldSql);

    for (uint64_t i = 0; i <= StmtPool::MAX_NB_CACHED_STMTS; i++) {
      const std::string sql = "CREATE TABLE POOLED_STMT_TEST_" + std::to_string(i) + "(ID INTEGER)";
      auto stmt = pool.getStmt(*conn, sql);
    }
    ASSERT_EQ(1, pool.getNbStmts());

    // Still fully usable after the flush, and its return re-caches it.
    heldStmt.executeNonQuery();
  }
  ASSERT_EQ(2, pool.getNbStmts());

  // The held statement's cache entry is genuinely usable: fetching it again finds the cached copy.
  {
    auto stmt = pool.getStmt(*conn, heldSql);
    ASSERT_EQ(1, pool.getNbStmts());
  }
  ASSERT_EQ(2, pool.getNbStmts());
}

TEST_F(cta_rdbms_StmtPoolTest, moveAssignment) {
  using namespace cta::rdbms;

  const Login login = Login::getInMemory();
  auto connFactory = wrapper::ConnFactoryFactory::create(login);
  auto conn = connFactory->create();
  const char* const sql = R"SQL(
    CREATE TABLE POOLED_STMT_TEST(ID INTEGER)
  )SQL";
  StmtPool pool;
  ASSERT_EQ(0, pool.getNbStmts());
  {
    Stmt stmt1 = pool.getStmt(*conn, sql);
    Stmt stmt2;
    stmt2 = std::move(stmt1);
    ASSERT_EQ(0, pool.getNbStmts());
  }
  ASSERT_EQ(1, pool.getNbStmts());
}

TEST_F(cta_rdbms_StmtPoolTest, moveConstructor) {
  using namespace cta::rdbms;

  const Login login = Login::getInMemory();
  auto connFactory = wrapper::ConnFactoryFactory::create(login);
  auto conn = connFactory->create();
  const char* const sql = R"SQL(
    CREATE TABLE POOLED_STMT_TEST(ID INTEGER)
  )SQL";
  StmtPool pool;
  ASSERT_EQ(0, pool.getNbStmts());
  {
    Stmt stmt1 = pool.getStmt(*conn, sql);
    Stmt stmt2(std::move(stmt1));
    ASSERT_EQ(0, pool.getNbStmts());
  }
  ASSERT_EQ(1, pool.getNbStmts());
}

TEST_F(cta_rdbms_StmtPoolTest, createSameTableInTwoSeparateInMemoryDatabases) {
  using namespace cta::rdbms;

  const char* const createTableSql = R"SQL(
    CREATE TABLE POOLED_STMT_TEST(ID INTEGER)
  )SQL";
  const char* const selectTableNamesSql = R"SQL(
      SELECT
        NAME AS NAME
      FROM
        SQLITE_MASTER
      WHERE
        TYPE = 'table'
      ORDER BY
        NAME;
  )SQL";

  // First in-memory database
  {
    const Login login = Login::getInMemory();
    auto connFactory = wrapper::ConnFactoryFactory::create(login);
    auto conn = connFactory->create();

    StmtPool pool;

    {
      Stmt stmt = pool.getStmt(*conn, selectTableNamesSql);
      auto rset = stmt.executeQuery();
      std::vector<std::string> names;
      while (rset.next()) {
        names.push_back(rset.columnString("NAME"));
      }
      ASSERT_EQ(0, names.size());
    }

    {
      Stmt stmt = pool.getStmt(*conn, createTableSql);
      stmt.executeNonQuery();
    }

    {
      Stmt stmt = pool.getStmt(*conn, selectTableNamesSql);
      auto rset = stmt.executeQuery();
      std::vector<std::string> names;
      while (rset.next()) {
        names.push_back(rset.columnString("NAME"));
      }
      ASSERT_EQ(1, names.size());
      ASSERT_EQ("POOLED_STMT_TEST", names.front());
    }
  }

  // Second in-memory database
  {
    const Login login = Login::getInMemory();
    auto connFactory = wrapper::ConnFactoryFactory::create(login);
    auto conn = connFactory->create();

    StmtPool pool;
    {
      Stmt stmt = pool.getStmt(*conn, selectTableNamesSql);
      auto rset = stmt.executeQuery();
      std::vector<std::string> names;
      while (rset.next()) {
        names.push_back(rset.columnString("NAME"));
      }
      ASSERT_EQ(0, names.size());
    }

    {
      Stmt stmt = pool.getStmt(*conn, createTableSql);
      stmt.executeNonQuery();
    }

    {
      Stmt stmt = pool.getStmt(*conn, selectTableNamesSql);
      auto rset = stmt.executeQuery();
      std::vector<std::string> names;
      while (rset.next()) {
        names.push_back(rset.columnString("NAME"));
      }
      ASSERT_EQ(1, names.size());
      ASSERT_EQ("POOLED_STMT_TEST", names.front());
    }
  }
}

TEST_F(cta_rdbms_StmtPoolTest, createSameTableInTwoSeparateInMemoryDatabases_getTableNames) {
  using namespace cta::rdbms;

  const char* const createTableSql = R"SQL(
    CREATE TABLE POOLED_STMT_TEST(ID INTEGER)
  )SQL";

  // First in-memory database
  {
    const Login login = Login::getInMemory();
    auto connFactory = wrapper::ConnFactoryFactory::create(login);
    auto conn = connFactory->create();

    StmtPool pool;

    ASSERT_TRUE(conn->getTableNames().empty());

    {
      Stmt stmt = pool.getStmt(*conn, createTableSql);
      stmt.executeNonQuery();
    }

    ASSERT_EQ(1, conn->getTableNames().size());
  }

  // Second in-memory database
  {
    const Login login = Login::getInMemory();
    auto connFactory = wrapper::ConnFactoryFactory::create(login);
    auto conn = connFactory->create();

    StmtPool pool;

    ASSERT_TRUE(conn->getTableNames().empty());

    {
      Stmt stmt = pool.getStmt(*conn, createTableSql);
      stmt.executeNonQuery();
    }

    ASSERT_EQ(1, conn->getTableNames().size());
  }
}

TEST_F(cta_rdbms_StmtPoolTest, sameSqlTwoCachedStmts) {
  using namespace cta::rdbms;

  const Login login = Login::getInMemory();
  auto connFactory = wrapper::ConnFactoryFactory::create(login);
  auto conn = connFactory->create();
  const char* const sql = R"SQL(
    CREATE TABLE POOLED_STMT_TEST(ID INTEGER)
  )SQL";
  StmtPool pool;
  ASSERT_EQ(0, pool.getNbStmts());
  {
    Stmt stmt1 = pool.getStmt(*conn, sql);
    Stmt stmt2 = pool.getStmt(*conn, sql);
    ASSERT_EQ(0, pool.getNbStmts());
  }
  ASSERT_EQ(2, pool.getNbStmts());
}

}  // namespace unitTests
