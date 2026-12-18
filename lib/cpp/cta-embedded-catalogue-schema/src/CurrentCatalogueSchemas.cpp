/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "embedded-catalogue-schema/CurrentCatalogueSchemas.hpp"

#include "embedded-catalogue-schema/CatalogueSchemaSql.hpp"

namespace cta::catalogue {

PostgresCatalogueSchema::PostgresCatalogueSchema() : CatalogueSchema(CatalogueSchemaSql::getCurrent("postgres")) {}

SqliteCatalogueSchema::SqliteCatalogueSchema() : CatalogueSchema(CatalogueSchemaSql::getCurrent("sqlite")) {}

#ifdef SUPPORT_OCCI
OracleCatalogueSchema::OracleCatalogueSchema() : CatalogueSchema(CatalogueSchemaSql::getCurrent("oracle")) {}
#endif

}  // namespace cta::catalogue
