/*
 * SPDX-FileCopyrightText: 2015 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <string>
#include <string_view>

namespace cta::catalogue::CatalogueSchemaSql {

/// @brief Return a pointer to SQL with static lifetime, or nullptr if the version is unknown.
/// For a known version, throw if the database type is unknown.
const std::string* find(std::string_view version, std::string_view database);

/** Return the embedded SQL or throw a CTA exception if the version or database type is unknown. */
const std::string& get(std::string_view version, std::string_view database);

/** Return the SQL for the schema version configured when CTA was built. */
const std::string& getCurrent(std::string_view database);

}  // namespace cta::catalogue::CatalogueSchemaSql
