/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "catalogue/CatalogueFactory.hpp"

#include "catalogue/Catalogue.hpp"
#include "common/exception/Exception.hpp"
#include "common/exception/NoSupportedDB.hpp"
#include "common/log/Logger.hpp"
#include "plugin-manager/PluginManager.hpp"
#include "rdbms/Login.hpp"

#include <string>

namespace cta::catalogue {

std::unique_ptr<Catalogue>
createCatalogue(const std::string& configPath, const CatalogueConnectionOptions& options, log::Logger& log) {
  const auto login = rdbms::Login::parseFile(configPath);
  auto factory = loadCatalogueFactory(login, options, log);
  auto catalogue = factory->create();
  // Connection options can contain credentials, so identify the configuration by its path.
  log(log::INFO,
      "Opened catalogue",
      {log::Param("catalogueDbType", rdbms::Login::dbTypeToString(login.dbType)),
       log::Param("catalogueConfigFile", configPath)});
  return catalogue;
}

std::string getConnectionString(const std::string& configPath) {
  return rdbms::Login::parseFile(configPath).connectionString;
}

std::unique_ptr<CatalogueFactory>
loadCatalogueFactory(const rdbms::Login& login, const CatalogueConnectionOptions& options, log::Logger& log) {
  static cta::plugin::Manager<
    cta::catalogue::CatalogueFactory,
    cta::plugin::Args<cta::log::Logger&, const uint64_t, const uint64_t, const uint32_t>,
    cta::plugin::Args<cta::log::Logger&, const cta::rdbms::Login&, const uint64_t, const uint64_t, const uint32_t>>
    pm;

  pm.onRegisterPlugin([](const auto& plugin) {
    // API VERSION CHECKING
    if (plugin.template GET<plugin::DATA::API_VERSION>() != VERSION_API) {
      std::ostringstream osErr;
      osErr << "Plugin API version mismatch: "
            << "API_VERSION = " << VERSION_API << ", PLUGIN_NAME = " << plugin.template GET<plugin::DATA::PLUGIN_NAME>()
            << ", PLUGIN_API_VERSION = " << plugin.template GET<plugin::DATA::API_VERSION>();
      throw exception::Exception(osErr.str());
    }
  });

  switch (login.dbType) {
    case rdbms::Login::DBTYPE_IN_MEMORY:
      pm.load("libctacatalogueinmemory.so." CTA_ABI_SOVERSION);
      if (!pm.isRegistered("ctacatalogueinmemory")) {
        pm.bootstrap("factory");
      }
      return pm.plugin("ctacatalogueinmemory")
        .make("InMemoryCatalogueFactory",
              log,
              options.connections,
              options.listingConnections,
              options.maxTriesToConnect);
    case rdbms::Login::DBTYPE_ORACLE:
#ifdef SUPPORT_OCCI
      pm.load("libctacatalogueocci.so." CTA_ABI_SOVERSION);
      if (!pm.isRegistered("ctacatalogueocci")) {
        pm.bootstrap("factory");
      }
      return pm.plugin("ctacatalogueocci")
        .make("OracleCatalogueFactory",
              log,
              login,
              options.connections,
              options.listingConnections,
              options.maxTriesToConnect);
#else
      throw exception::NoSupportedDB("Oracle Catalogue Schema is not supported. Compile CTA with Oracle support.");
#endif
    case rdbms::Login::DBTYPE_POSTGRESQL:
      pm.load("libctacataloguepostgres.so." CTA_ABI_SOVERSION);
      if (!pm.isRegistered("ctacataloguepostgres")) {
        pm.bootstrap("factory");
      }
      return pm.plugin("ctacataloguepostgres")
        .make("PostgresqlCatalogueFactory",
              log,
              login,
              options.connections,
              options.listingConnections,
              options.maxTriesToConnect);
    case rdbms::Login::DBTYPE_SQLITE:
      throw exception::Exception("Sqlite file based databases are not supported");
    case rdbms::Login::DBTYPE_NONE:
      throw exception::Exception("Cannot create a catalogue without a database type");
    default: {
      exception::NoSupportedDB ex;
      ex.getMessage() << "Unknown database type: value=" << login.dbType;
      throw ex;
    }
  }
}

}  // namespace cta::catalogue
