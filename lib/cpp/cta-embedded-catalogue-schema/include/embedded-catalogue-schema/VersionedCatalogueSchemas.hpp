/*
 * SPDX-FileCopyrightText: 2015 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "embedded-catalogue-schema/CatalogueSchema.hpp"

#include <string>

namespace cta::catalogue {

/** SQL for creating a specific version of the Oracle catalogue schema. */
struct OracleVersionedCatalogueSchema : public CatalogueSchema {
  explicit OracleVersionedCatalogueSchema(const std::string& catalogueVersion);
};

/** SQL for creating a specific version of the PostgreSQL catalogue schema. */
struct PostgresVersionedCatalogueSchema : public CatalogueSchema {
  explicit PostgresVersionedCatalogueSchema(const std::string& catalogueVersion);
};

}  // namespace cta::catalogue
