/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "embedded-catalogue-schema/CatalogueSchema.hpp"

namespace cta::catalogue {

/** SQL for creating the current PostgreSQL catalogue schema. */
struct PostgresCatalogueSchema : public CatalogueSchema {
  PostgresCatalogueSchema();
};

/** SQL for creating the current SQLite catalogue schema. */
struct SqliteCatalogueSchema : public CatalogueSchema {
  SqliteCatalogueSchema();
};

/** SQL for creating the current Oracle catalogue schema. */
struct OracleCatalogueSchema : public CatalogueSchema {
  OracleCatalogueSchema();
};

}  // namespace cta::catalogue
