/*
 * SPDX-FileCopyrightText: 2015 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "embedded-catalogue-schema/VersionedCatalogueSchemas.hpp"

#include "embedded-catalogue-schema/CatalogueSchemaSql.hpp"

namespace cta::catalogue {

OracleVersionedCatalogueSchema::OracleVersionedCatalogueSchema(const std::string& schemaVersion)
    : CatalogueSchema(CatalogueSchemaSql::get(schemaVersion, "oracle")) {}

PostgresVersionedCatalogueSchema::PostgresVersionedCatalogueSchema(const std::string& schemaVersion)
    : CatalogueSchema(CatalogueSchemaSql::get(schemaVersion, "postgres")) {}

}  // namespace cta::catalogue
