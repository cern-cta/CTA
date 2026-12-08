/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/process/threading/RWLock.hpp"
#include "rdbms/Login.hpp"
#include "rdbms/wrapper/ConnWrapper.hpp"
#include "rdbms/wrapper/Postgres.hpp"

#include <cstdint>
#include <list>
#include <memory>
#include <string>
#include <vector>

namespace cta::rdbms::wrapper {

class PostgresStmt;
class PostgresRset;
class PostgresColumn;

class PostgresConn : public ConnWrapper {
public:
  /**
   * The PostgresStmt and PostgresRset classes need to use the RWLock in this class and use various private methods.
   */
  friend PostgresStmt;
  friend PostgresRset;
  friend PostgresColumn;

  /**
   * Constructor
   *
   * @param login The database login information.
   */
  explicit PostgresConn(const rdbms::Login& login);

  /**
   * Destructor.
   */
  ~PostgresConn() override;

  /**
   * Idempotent close() method.  The destructor calls this method.
   */
  void close() override;

  /**
   * Commits the current transaction.
   */
  void commit() override;

  /**
   * Creates a prepared statement.
   *
   * @param sql The SQL statement.
   * @return The prepared statement.
   */
  std::unique_ptr<StmtWrapper> createStmt(const std::string& sql) override;

  /**
   * Executes the sql string, without returning any result set.
   *
   * @param sql The SQL statement.
   */
  void executeNonQuery(const std::string& sql) override;

  /**
   * Returns the autocommit mode of the connection.
   *
   * @return The autocommit mode of the connection.
   */
  AutocommitMode getAutocommitMode() const noexcept override;

  /**
   * Returns the names of all the sequences in the database schema in
   * alphabetical order.
   *
   * @return The names of all the sequences in the database schema in
   * alphabetical order.
   */
  std::vector<std::string> getSequenceNames() override;

  /**
   * Returns the names of all the triggers in the database schema in
   * alphabetical order.
   *
   * If the underlying database technologies does not supported triggers then
   * this method simply returns an empty list.
   *
   * @return The names of all the triggers in the database schema in
   * alphabetical order.
   */
  std::vector<std::string> getTriggerNames() override;

  /**
   * Returns the names of all the tables that have been set as PARALLEL
   * in alphabetical order.
   *
   * If the underlying database technologies does not support PARALLEL
   * them this method simply returns an empty list.
   *
   * @return the names of all the tables that have been set as PARALLEL
   * in alphabetical order.
   */
  std::vector<std::string> getParallelTableNames() override;

  /**
   * Returns the Constraint names of a given table in the database schema
   * @param tableName the table name to get the constraint names from
   * @return the list of the names of the constraints that the given table has.
   */
  std::vector<std::string> getConstraintNames(const std::string& tableName) override;

  /**
   *
   * Returns the stored procedure names of the database
   *
   * If the underlying database technologies does not support stored procedures informations
   * this method simply returns an empty list.
   *
   * @return the list of the names of the stored procedures in the database
   */
  std::vector<std::string> getStoredProcedureNames() override;

  /**
   * Returns the synonym names of the database
   *
   * If the underlying database technologies does not support synonym informations
   * this method simply returns an empty list.
   *
   * @return the list of the names of the synonyms in the database
   */
  std::vector<std::string> getSynonymNames() override;

  /**
   * Returns the type names of the database (in the public schema)
   *
   * If the underlying database technologies does not support type informations
   * this method simply returns an empty list.
   *
   * @return the list of the names of the types in the database
   */
  std::vector<std::string> getTypeNames() override;

  /**
 * Returns the view names of the database (in the public schema)
 *
 * If the underlying database technologies does not support view informations
 * this method simply returns an empty list.
 *
 * @return the list of the names of the views in the database
 */
  std::vector<std::string> getViewNames() override;

  /**
   * Returns the names of all the column and their type as a map for the given
   * table in the database schema.
   *
   * @param tableName The table name to get the columns.
   * @return The map of types by name of all the columns for the given table in the database schema.
   */
  std::map<std::string, std::string, std::less<>> getColumns(const std::string& tableName) override;

  /**
   * Returns the names of all the tables in the database schema in alphabetical
   * order.
   *
   * @return The names of all the tables in the database schema in alphabetical
   * order.
   */
  std::vector<std::string> getTableNames() override;

  /**
   * Returns the names of all the indices in the database schema in alphabetical
   * order and in upper case.
   *
   * @return The names of all the indices in the database schema in alphabetical
   * order and in upper case.
   */
  std::vector<std::string> getIndexNames() override;

  /**
   * Returns true if this connection is open.
   */
  bool isOpen() const override;

  /**
   * Rolls back the current transaction.
   */
  void rollback() override;

  /**
   * Sets the autocommit mode of the connection.
   *
   * @param autocommitMode The autocommit mode of the connection.
   * @throw AutocommitModeNotSupported If the specified autocommit mode is not
   * supported.
   */
  void setAutocommitMode(const AutocommitMode autocommitMode) override;

  std::string getDbNamespace() const override;

private:
  /**
   * Closes the conneciton, freeing the underlying libpq conneciton.
   * Used by the public close() mehtod, without locking.
   */
  void closeAssumeLocked();

  /**
   * Queues a server-side prepared statement for deallocation at the next safe point.
   *
   * Issuing DEALLOCATE immediately is only safe when the connection is idle: inside an open
   * transaction a failed DEALLOCATE aborts the caller's transaction, and while an async command is
   * in progress any synchronous command interrupts it (see m_asyncInProgress). Statement wrappers
   * are destroyed at arbitrary such moments - in particular when the statement cache evicts them
   * (StmtPool::returnStmt()) - so their server-side names are only recorded here, and
   * deallocateDeferredStmtsAssumeLocked() releases them once the connection is provably idle.
   *
   * Assumes the connection lock is held.
   *
   * @param stmt The name of the statement to be deallocated later.
   */
  void deferDeallocateStmt(const std::string& stmt);

  /**
   * Deallocates all deferred server-side prepared statements in one round trip.
   *
   * Call only with the connection write-locked, open, no async command in progress and no open
   * transaction (PQTRANS_IDLE): the only state in which DEALLOCATE cannot disturb the caller.
   * Failures are swallowed and the queue cleared either way - an orphaned server-side statement
   * is released at session end at the latest, while throwing here would fail an unrelated commit.
   */
  void deallocateDeferredStmtsAssumeLocked();

  /**
   * Get the libpq postgres connection
   */
  PGconn* get() { return m_pgsqlConn; }

  /**
   * Getter for m_asyncInProgress
   *
   * @return m_asyncInProgress
   */
  bool isAsyncInProgress() const { return m_asyncInProgress; }

  /**
   * Indicates if this connection is open. This is an internal funciton,
   * used by the public isOpen() method, without locking.
   *
   * @return true if this connection is open.
   */
  bool isOpenAssumeLocked() const;

  /**
   * Returns the name to be used for the next statement on this connection
   *
   * @return Name for next statement
   */
  std::string nextStmtName();

  /**
   * Function for handling postgres notices.
   * This is a static member function.
   */
  static void noticeProcessor(void* arg, const char* message);

  /**
   * Setter for m_asyncInProgress
   *
   * @val Indicates if async command is ongoing.
   */
  void setAsyncInProgress(const bool val) { m_asyncInProgress = val; }

  /**
   * Conditionally throws a DB related exception if the result status is not the expected one
   *
   * @param res The PGresult
   * @parm requiredStatus The required status
   * @param prefix A prefix to place in the message if it is thrown
   */
  void throwDBIfNotStatus(const PGresult* res, const ExecStatusType requiredStatus, const std::string& prefix);

  /**
   * RW lock used to serialize access to the database connection or access to connection parameters.
   */
  mutable threading::RWLock m_lock;

  /**
   * represent postgres connection, used by libpq
   */
  PGconn* m_pgsqlConn = nullptr;

  /**
   * indicate if we have sent a command that will send results or take data while
   * it is processed by the server.
   * New async (PQSend.. or a COPY) requests can not be started during this time, and
   * if new sync commands are sent they will interrupt communiction with the
   * ongoing async command.
   */
  bool m_asyncInProgress = false;

  /**
   * Server-side prepared statement names awaiting deallocation at the next safe point.
   * See deferDeallocateStmt().
   */
  std::vector<std::string> m_stmtsToDeallocate;

  /**
   * Counter for number of statements ever created.
   * Used to ensure unique statement naming on the conneciton.
   */
  uint64_t m_nStmts = 0;

  std::string m_dbNamespace;

};  // class PostgresConn

}  // namespace cta::rdbms::wrapper
