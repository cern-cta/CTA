# SPDX-FileCopyrightText: 2015 CERN
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_subdirectory("${CTA_CATALOGUE_SCHEMA_DIR}" cta-catalogue-schema)

set(current_schema_version "${CTA_CATALOGUE_SCHEMA_VERSION_MAJOR}.${CTA_CATALOGUE_SCHEMA_VERSION_MINOR}")

# CreateAllSchemasSQL.sh combines common_catalogue_schema.sql with the version and each database's header and trailer.
# Use the resulting files (e.g. postgres_catalogue_schema.sql) for the current version.
set(current_sql_dir "${CMAKE_CURRENT_BINARY_DIR}/cta-catalogue-schema")

# Other versions have complete SQL files in the submodule, e.g. 14.0/postgres_catalogue_schema.sql.
file(GLOB versions CONFIGURE_DEPENDS RELATIVE "${CTA_CATALOGUE_SCHEMA_DIR}"
  "${CTA_CATALOGUE_SCHEMA_DIR}/[0-9]*.[0-9]*")
list(REMOVE_ITEM versions "${current_schema_version}")
set(schema_dirs)
foreach(version IN LISTS versions)
  if(version MATCHES "^[0-9]+[.][0-9]+$" AND IS_DIRECTORY "${CTA_CATALOGUE_SCHEMA_DIR}/${version}")
    list(APPEND schema_dirs "${CTA_CATALOGUE_SCHEMA_DIR}/${version}")
  endif()
endforeach()

# Passing the directories on the command line tracks version removals. File dependencies track SQL edits.
set(schema_inputs)
foreach(dir IN LISTS schema_dirs current_sql_dir)
  foreach(database oracle sqlite postgres)
    list(APPEND schema_inputs "${dir}/${database}_catalogue_schema.sql")
  endforeach()
endforeach()

set(schema_source "${CMAKE_CURRENT_BINARY_DIR}/generated/CatalogueSchemaSql.cpp")
set(schema_template "${CMAKE_CURRENT_SOURCE_DIR}/src/CatalogueSchemaSql.cpp.in")
set(schema_generator "${PROJECT_SOURCE_DIR}/ci/build/generate_catalogue_schemas.py")
add_custom_command(
  OUTPUT "${schema_source}"
  COMMAND "${Python3_EXECUTABLE}" "${schema_generator}"
    --current-version "${current_schema_version}" --current-sql-dir "${current_sql_dir}"
    "${schema_template}" "${schema_source}" ${schema_dirs}
  DEPENDS create_all_schemas_SQL ${schema_inputs} "${schema_template}" "${schema_generator}"
  VERBATIM
)

add_library(cta-embedded-catalogue-schema SHARED
  "${schema_source}"
  src/CatalogueSchema.cpp
  src/CurrentCatalogueSchemas.cpp
  src/VersionedCatalogueSchemas.cpp
)
add_public_headers(cta-embedded-catalogue-schema)
target_link_libraries(cta-embedded-catalogue-schema PRIVATE ctacommon)
if(CTA_WITH_ORACLE)
  target_compile_definitions(cta-embedded-catalogue-schema PRIVATE SUPPORT_OCCI)
endif()
set_target_properties(cta-embedded-catalogue-schema PROPERTIES VERSION "${CTA_LIBVERSION}" SOVERSION "${CTA_SOVERSION}")
install(TARGETS cta-embedded-catalogue-schema DESTINATION ${CMAKE_INSTALL_LIBDIR})
