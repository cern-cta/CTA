/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "rdbms/AutocommitMode.hpp"
#include "rdbms/Constants.hpp"
#include "rdbms/wrapper/ParamNameToIdx.hpp"
#include "rdbms/wrapper/RsetWrapper.hpp"

#include <memory>
#include <optional>
#include <stdint.h>
#include <string>
#include <vector>

namespace cta::rdbms::wrapper {

/**
 * Abstract class specifying the interface to a database statement.
 */
class StmtWrapper {
public:
  /**
   * Constructor
   *
   * @param sql The SQL statement
   */
  explicit StmtWrapper(const std::string& sql);

  /**
   * Destructor.
   */
  virtual ~StmtWrapper() = 0;

  /**
   * Deletion of the copy constructor.
   */
  StmtWrapper(StmtWrapper&) = delete;

  /**
   * Deletion of the move constructor.
   */
  StmtWrapper(StmtWrapper&&) = delete;

  /**
   * Deletion of the copy assignment operator.
   */
  StmtWrapper& operator=(const StmtWrapper&) = delete;

  /**
   * Deletion of the move assignment operator.
   */
  StmtWrapper& operator=(StmtWrapper&&) = delete;

  /**
   * Clears the prepared statement so that it is ready to be reused, without the need to bind new variables.
   */
  virtual void resetQuery() = 0;

  /**
   * Clears the prepared statement so that it is ready to be reused. Variables will need to be bound again.
   */
  virtual void clear() = 0;

  /**
   * Idempotent close() method.  The destructor calls this method.
   */
  virtual void close() = 0;

  /**
   * Returns the SQL statement.
   *
   * @return The SQL statement.
   */
  const std::string& getSql() const;

  /**
   * Returns the index of the specified SQL parameter.
   *
   * @param paramName The name of the SQL parameter.
   * @return The index of the SQL parameter.
   */
  uint32_t getParamIdx(const std::string& paramName) const;

  /**
   * Binds an SQL parameter.
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  virtual void bindUint8(const std::string& paramName, const std::optional<uint8_t>& paramValue) = 0;

  /**
   * Binds an SQL parameter.
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  virtual void bindUint16(const std::string& paramName, const std::optional<uint16_t>& paramValue) = 0;

  /**
   * Binds an SQL parameter.
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  virtual void bindUint32(const std::string& paramName, const std::optional<uint32_t>& paramValue) = 0;

  /**
   * Binds an SQL parameter.
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  virtual void bindUint64(const std::string& paramName, const std::optional<uint64_t>& paramValue) = 0;

  /**
   * Binds an SQL parameter.
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  virtual void bindDouble(const std::string& paramName, const std::optional<double>& paramValue) = 0;

  /**
   * Binds an SQL parameter.
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  void bindBool(const std::string& paramName, const std::optional<bool>& paramValue);

  /**
   * Binds an SQL parameter of type binary string (byte array).
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  virtual void bindBlob(const std::string& paramName, const std::string& paramValue) = 0;

  /**
   * Binds an SQL parameter of type optional-string.
   *
   * Please note that this method will throw an exception if the optional string
   * parameter has the empty string as its value.  An optional string parameter
   * should either have a non-empty string value or no value at all.
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  void bindString(const std::string& paramName, const std::string& paramValue) {
    const std::optional<std::string> optionalParamValue(paramValue);
    bindString(paramName, optionalParamValue);
  }

  /**
   * Binds an SQL parameter of type optional-string.
   *
   * Please note that this method will throw an exception if the optional string
   * parameter has the empty string as its value.  An optional string parameter
   * should either have a non-empty string value or no value at all.
   *
   * @param paramName The name of the parameter.
   * @param paramValue The value to be bound.
   */
  virtual void bindString(const std::string& paramName, const std::optional<std::string>& paramValue) = 0;

  /**
   * Binds an SQL parameter as an ARRAY of unsigned 64-bit integers, so a whole batch can go
   * through ONE placeholder and the SQL text stays constant whatever the batch size or content.
   * A constant text is what lets the per-connection statement cache and the server-side prepared
   * statement (and its plan) be reused across batches, instead of growing by one entry per batch
   * as inlined id lists do.
   *
   * The statement must cast the parameter to the array type it needs, e.g.
   * "WHERE JOB_ID = ANY(:JOB_IDS::BIGINT[])" or "... FROM UNNEST(:IDS::BIGINT[]) AS T(ID)".
   * An empty vector binds an empty array, which matches nothing.
   *
   * Only implemented where the database has native array parameters (PostgreSQL); the default
   * throws, so an unsupported backend fails loudly rather than corrupting a query.
   *
   * @param paramName The name of the parameter.
   * @param paramValues The values to be bound as one array.
   */
  virtual void bindUint64Array(const std::string& paramName, const std::vector<uint64_t>& paramValues);

  /**
   * Binds an SQL parameter as an ARRAY of strings. See bindUint64Array() for the contract; the
   * statement casts the parameter to the element type it needs (e.g. ::TEXT[] - or ::BIGINT[] for
   * decimal id strings, which PostgreSQL parses element-wise). Elements are quoted and escaped by
   * the implementation, so any string content is safe.
   *
   * @param paramName The name of the parameter.
   * @param paramValues The values to be bound as one array.
   */
  virtual void bindStringArray(const std::string& paramName, const std::vector<std::string>& paramValues);

  /**
   *  Executes the statement and returns the result set.
   *
   *  @return The result set.
   */
  virtual std::unique_ptr<RsetWrapper> executeQuery() = 0;

  /**
   * Executes the statement.
   */
  virtual void executeNonQuery() = 0;

  /**
   * Returns the number of rows affected by the last execution of this
   * statement.
   *
   * @return The number of affected rows.
   */
  virtual uint64_t getNbAffectedRows() const = 0;

  /**
   * Returns the SQL string to be used in an exception message.  The string
   * will be clipped at a maxmum of c_maxSqlLenInExceptions characters.  If the
   * string is actually clipped then the three last characters will be an
   * replaced by an ellipsis of three dots, in other word "...".  These 3
   * characters will indicate to the reader of the exception message that the
   * SQL statement has been clipped.
   *
   * @param maxSqlLenInExceptions The maximum length an SQL statement can have
   * in an exception error message.
   * @return The SQL string to be used in an exception message.
   */
  std::string getSqlForException(const std::string::size_type maxSqlLenInExceptions = MAX_SQL_LEN_IN_EXCEPTIONS) const;

  /**
   * @brief Get the database system identifier.
   *
   * This should return the OpenTelemetry semantic convention attribute
   * `db.system`. It identifies which kind of database management system
   * (DBMS) is in use. Typical values include:
   *   - "postgresql"
   *   - "mysql"
   *   - "oracle"
   *   - "other_sql"
   *
   * @return A string identifying the DBMS product.
   */
  virtual std::string getDbSystemName() const = 0;

  /**
   * @brief Get the logical database namespace.
   *
   * This should return the OpenTelemetry semantic convention attribute
   * `db.namespace`. It identifies the logical database, schema, or
   * namespace where the operation is executed.
   *
   * @return A string representing the database namespace.
   */
  virtual std::string getDbNamespace() const = 0;

  /**
   * @brief Get the query type string describing the query type.
   *
   * This should return the OpenTelemetry semantic convention attribute
   * `db.query.summary`. It identifies the query type being executed.
   *
   * @return A string representing the query type.
   */
  const std::string getDbQuerySummary() const;

  /**
   * @brief Set the query type string describing the query type.
   *
   * This should set m_queryType to be later used for the OpenTelemetry
   * semantic convention attribute `db.query.summary`.
   * It identifies the query type being executed.
   */
  void setDbQuerySummary(const std::string& optQuerySummary);

private:
  /**
   * The SQL statement.
   */
  std::string m_sql;

  /**
   * The Query type description for OpenTelemetry.
   */
  std::string m_queryType = "";

  /**
   * Map from SQL parameter name to parameter index.
   */
  ParamNameToIdx m_paramNameToIdx;

};  // class StmtWrapper

}  // namespace cta::rdbms::wrapper
