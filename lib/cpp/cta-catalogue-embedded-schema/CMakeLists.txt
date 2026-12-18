# SPDX-FileCopyrightText: 2015 CERN
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_subdirectory("${CTA_CATALOGUE_SCHEMA_DIR}" cta-catalogue-schema)

set(current_schema_version "${CTA_CATALOGUE_SCHEMA_VERSION_MAJOR}.${CTA_CATALOGUE_SCHEMA_VERSION_MINOR}")

# CreateAllSchemasSQL.sh combines common_catalogue_schema.sql with the version and each database's header and trailer.
# Use the resulting files (e.g. postgres_catalogue_schema.sql) for the current version.
set(current_sql_dir "${CMAKE_CURRENT_BINARY_DIR}/cta-catalogue-schema")

# Other versions have complete SQL files in the submodule, e.g. 14.0/postgres_catalogue_schema.sql.
file(GLOB schema_dirs CONFIGURE_DEPENDS "${CTA_CATALOGUE_SCHEMA_DIR}/[0-9]*.[0-9]*")
list(REMOVE_ITEM schema_dirs "${CTA_CATALOGUE_SCHEMA_DIR}/${current_schema_version}")
foreach(dir IN LISTS schema_dirs)
  if(NOT IS_DIRECTORY "${dir}" OR NOT dir MATCHES "/[0-9]+[.][0-9]+$")
    list(REMOVE_ITEM schema_dirs "${dir}")
  endif()
endforeach()

# CONFIGURE_DEPENDS refreshes schema_dirs when version directories are added or removed.
# Changing the generator's directory arguments makes Ninja regenerate CatalogueSchemaSql.cpp.
# SQL file dependencies also trigger regeneration when file contents change.
set(schema_inputs)
foreach(dir IN LISTS schema_dirs current_sql_dir)
  foreach(database oracle sqlite postgres)
    list(APPEND schema_inputs "${dir}/${database}_catalogue_schema.sql")
  endforeach()
endforeach()

set(schema_source "${CMAKE_CURRENT_BINARY_DIR}/generated/CatalogueSchemaSql.cpp")
set(schema_template "${CMAKE_CURRENT_SOURCE_DIR}/src/CatalogueSchemaSql.cpp.in")
set(schema_generator "${CMAKE_CURRENT_SOURCE_DIR}/scripts/generate_catalogue_schemas.py")
add_custom_command(
  OUTPUT "${schema_source}"
  COMMAND "${Python3_EXECUTABLE}" "${schema_generator}"
    --current-version "${current_schema_version}" --current-sql-dir "${current_sql_dir}"
    "${schema_template}" "${schema_source}" ${schema_dirs}
  DEPENDS create_all_schemas_SQL ${schema_inputs} "${schema_template}" "${schema_generator}"
  VERBATIM
)

add_library(cta-catalogue-embedded-schema SHARED "${schema_source}")
add_public_headers(cta-catalogue-embedded-schema)
target_link_libraries(cta-catalogue-embedded-schema PRIVATE ctacommon)
set_target_properties(cta-catalogue-embedded-schema PROPERTIES VERSION "${CTA_LIBVERSION}" SOVERSION "${CTA_SOVERSION}")
install(TARGETS cta-catalogue-embedded-schema DESTINATION ${CMAKE_INSTALL_LIBDIR})
