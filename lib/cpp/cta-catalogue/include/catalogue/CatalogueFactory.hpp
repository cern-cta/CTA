/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>
#include <memory>
#include <string>

namespace cta::log {
class Logger;
}

namespace cta::rdbms {
class Login;
}

namespace cta::catalogue {

class Catalogue;

struct CatalogueConnectionOptions {
  uint64_t connections = 1;
  // Long-running listings use a separate connection pool.
  uint64_t listingConnections = 1;
  uint32_t maxTriesToConnect = 3;
};

/// Open the catalogue from its configuration file.
std::unique_ptr<Catalogue>
createCatalogue(const std::string& configPath, const CatalogueConnectionOptions& options, log::Logger& log);

/// Read the connection string for display without opening the catalogue.
std::string getConnectionString(const std::string& configPath);

/// Implemented by catalogue plugins to create independent catalogue instances.
class CatalogueFactory {
public:
  virtual ~CatalogueFactory() = default;
  virtual std::unique_ptr<Catalogue> create() = 0;
};

/// Load the plugin selected by the database login and return its configured factory.
std::unique_ptr<CatalogueFactory>
loadCatalogueFactory(const rdbms::Login& login, const CatalogueConnectionOptions& options, log::Logger& log);

}  // namespace cta::catalogue
