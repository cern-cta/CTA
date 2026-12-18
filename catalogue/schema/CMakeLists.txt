# SPDX-FileCopyrightText: 2015 CERN
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_subdirectory("${CTA_CATALOGUE_SCHEMA_DIR}" cta-catalogue-schema)

set(current_schema_version "${CTA_CATALOGUE_SCHEMA_VERSION_MAJOR}.${CTA_CATALOGUE_SCHEMA_VERSION_MINOR}")
file(GLOB schema_versions CONFIGURE_DEPENDS RELATIVE "${CTA_CATALOGUE_SCHEMA_DIR}"
  "${CTA_CATALOGUE_SCHEMA_DIR}/[0-9]*.[0-9]*")
# Include the current version even if CreateAllSchemasSQL.sh has yet to create its <major>.<minor>/ directory.
list(REMOVE_ITEM schema_versions "${current_schema_version}")
list(APPEND schema_versions "${current_schema_version}")

# In lib/schemas/cta-catalogue-schema/, CMake fills in the version in insert_cta_catalogue_version.sql.in.
# CreateAllSchemasSQL.sh combines that SQL with common_catalogue_schema.sql and each database's header and trailer.
# For PostgreSQL it uses postgres_catalogue_schema_header.sql and postgres_catalogue_schema_trailer.sql.
# Use <build>/catalogue/schema/cta-catalogue-schema/postgres_catalogue_schema.sql for the current version.
# For earlier versions, use the complete files in the submodule, e.g. 14.0/postgres_catalogue_schema.sql.
set(schema_inputs)
set(schema_entries "")
foreach(schema_version IN LISTS schema_versions)
  set(schema_dir "${CTA_CATALOGUE_SCHEMA_DIR}/${schema_version}")
  if(schema_version STREQUAL current_schema_version)
    set(schema_dir "${CMAKE_CURRENT_BINARY_DIR}/cta-catalogue-schema")
  elseif(NOT schema_version MATCHES "^[0-9]+[.][0-9]+$" OR NOT IS_DIRECTORY "${schema_dir}")
    continue()
  endif()
  foreach(database oracle sqlite postgres)
    set(schema_sql "${schema_dir}/${database}_catalogue_schema.sql")
    list(APPEND schema_inputs "${schema_sql}")
    string(APPEND schema_entries "${schema_version} ${database} ${schema_sql}\n")
  endforeach()
endforeach()

# Depend on the list so removing a version regenerates the C++ source even if the remaining SQL files are unchanged.
set(schema_list "${CMAKE_CURRENT_BINARY_DIR}/catalogue-schemas.txt")
file(GENERATE OUTPUT "${schema_list}" CONTENT "${schema_entries}")

set(schema_source "${CMAKE_CURRENT_BINARY_DIR}/generated/CatalogueSchemaSql.cpp")
set(schema_template "${CMAKE_CURRENT_SOURCE_DIR}/CatalogueSchemaSql.cpp.in")
set(schema_generator "${PROJECT_SOURCE_DIR}/ci/build/generate_catalogue_schemas.py")
add_custom_command(
  OUTPUT "${schema_source}"
  COMMAND "${Python3_EXECUTABLE}" "${schema_generator}"
    --current-version "${current_schema_version}" "${schema_list}" "${schema_template}" "${schema_source}"
  DEPENDS create_all_schemas_SQL ${schema_inputs} "${schema_list}" "${schema_template}" "${schema_generator}"
  VERBATIM
)

# Attach the generation rule here so ctacatalogue in the parent directory can depend on it.
add_custom_target(generate_catalogue_schema_sql DEPENDS "${schema_source}")
add_dependencies(ctacatalogue generate_catalogue_schema_sql)
target_sources(ctacatalogue PRIVATE
  "${schema_source}"
  CatalogueSchema.cpp
  CurrentCatalogueSchemas.cpp
  VersionedCatalogueSchemas.cpp
)
