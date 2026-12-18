/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "catalogue/schema/SchemaComparer.hpp"

namespace cta::catalogue {

SchemaComparer::SchemaComparer(const std::string& databaseToCheckName, DatabaseMetadataGetter& catalogueMetadataGetter)
    : m_databaseToCheckName(databaseToCheckName),
      m_databaseMetadataGetter(catalogueMetadataGetter) {}

}  // namespace cta::catalogue
