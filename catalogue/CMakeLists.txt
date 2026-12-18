# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


add_subdirectory(${CTA_CATALOGUE_SCHEMA_DIR} cta-catalogue-schema)

include_directories (${PostgreSQL_INCLUDE_DIRS})

if(CTA_WITH_ORACLE)
  include_directories (${ORACLE-INSTANTCLIENT_INCLUDE_DIRS})
  add_compile_definitions(SUPPORT_OCCI)
endif ()

add_compile_options(-Wshadow)

set(CATALOGUE_LIB_SRC_FILES
  ArchiveFileRow.cpp
  ArchiveFileRowWithoutTimestamps.cpp
  CatalogueFactoryFactory.cpp
  CatalogueSchema.cpp
  CmdLineTool.cpp
  dummy/DummyAdminUserCatalogue.cpp
  dummy/DummyArchiveFileCatalogue.cpp
  dummy/DummyArchiveRouteCatalogue.cpp
  dummy/DummyCatalogue.cpp
  dummy/DummyDiskInstanceCatalogue.cpp
  dummy/DummyDiskInstanceSpaceCatalogue.cpp
  dummy/DummyDiskSystemCatalogue.cpp
  dummy/DummyDriveConfigCatalogue.cpp
  dummy/DummyDriveStateCatalogue.cpp
  dummy/DummyFileRecycleLogCatalogue.cpp
  dummy/DummyLogicalLibraryCatalogue.cpp
  dummy/DummyMediaTypeCatalogue.cpp
  dummy/DummyMountPolicyCatalogue.cpp
  dummy/DummyRequesterActivityMountRuleCatalogue.cpp
  dummy/DummyRequesterGroupMountRuleCatalogue.cpp
  dummy/DummyRequesterMountRuleCatalogue.cpp
  dummy/DummySchemaCatalogue.cpp
  dummy/DummyStorageClassCatalogue.cpp
  dummy/DummyTapeCatalogue.cpp
  dummy/DummyTapeFileCatalogue.cpp
  dummy/DummyTapePoolCatalogue.cpp
  dummy/DummyVirtualOrganizationCatalogue.cpp
  rdbms/RdbmsAdminUserCatalogue.cpp
  rdbms/RdbmsArchiveFileCatalogue.cpp
  rdbms/RdbmsArchiveRouteCatalogue.cpp
  rdbms/RdbmsCatalogue.cpp
  rdbms/RdbmsCatalogueGetArchiveFilesForRepackItor.cpp
  rdbms/RdbmsCatalogueGetArchiveFilesItor.cpp
  rdbms/RdbmsCatalogueGetFileRecycleLogItor.cpp
  rdbms/RdbmsCatalogueGetTapesItor.cpp
  rdbms/RdbmsCatalogueTapeContentsItor.cpp
  rdbms/RdbmsCatalogueUtils.cpp
  rdbms/RdbmsDiskInstanceCatalogue.cpp
  rdbms/RdbmsDiskInstanceSpaceCatalogue.cpp
  rdbms/RdbmsDiskSystemCatalogue.cpp
  rdbms/RdbmsDriveConfigCatalogue.cpp
  rdbms/RdbmsDriveStateCatalogue.cpp
  rdbms/RdbmsFileRecycleLogCatalogue.cpp
  rdbms/RdbmsLogicalLibraryCatalogue.cpp
  rdbms/RdbmsMediaTypeCatalogue.cpp
  rdbms/RdbmsMountPolicyCatalogue.cpp
  rdbms/RdbmsPhysicalLibraryCatalogue.cpp
  rdbms/RdbmsRequesterActivityMountRuleCatalogue.cpp
  rdbms/RdbmsRequesterGroupMountRuleCatalogue.cpp
  rdbms/RdbmsRequesterMountRuleCatalogue.cpp
  rdbms/RdbmsSchemaCatalogue.cpp
  rdbms/RdbmsStorageClassCatalogue.cpp
  rdbms/RdbmsTapeCatalogue.cpp
  rdbms/RdbmsTapeFileCatalogue.cpp
  rdbms/RdbmsTapePoolCatalogue.cpp
  rdbms/RdbmsVirtualOrganizationCatalogue.cpp
  retrywrappers/AdminUserCatalogueRetryWrapper.cpp
  retrywrappers/ArchiveFileCatalogueRetryWrapper.cpp
  retrywrappers/ArchiveRouteCatalogueRetryWrapper.cpp
  retrywrappers/CatalogueRetryWrapper.cpp
  retrywrappers/DiskInstanceCatalogueRetryWrapper.cpp
  retrywrappers/DiskInstanceSpaceCatalogueRetryWrapper.cpp
  retrywrappers/DiskSystemCatalogueRetryWrapper.cpp
  retrywrappers/DriveConfigCatalogueRetryWrapper.cpp
  retrywrappers/DriveStateCatalogueRetryWrapper.cpp
  retrywrappers/FileRecycleLogCatalogueRetryWrapper.cpp
  retrywrappers/LogicalLibraryCatalogueRetryWrapper.cpp
  retrywrappers/MediaTypeCatalogueRetryWrapper.cpp
  retrywrappers/MountPolicyCatalogueRetryWrapper.cpp
  retrywrappers/PhysicalLibraryCatalogueRetryWrapper.cpp
  retrywrappers/RequesterActivityMountRuleCatalogueRetryWrapper.cpp
  retrywrappers/RequesterGroupMountRuleCatalogueRetryWrapper.cpp
  retrywrappers/RequesterMountRuleCatalogueRetryWrapper.cpp
  retrywrappers/SchemaCatalogueRetryWrapper.cpp
  retrywrappers/StorageClassCatalogueRetryWrapper.cpp
  retrywrappers/TapeCatalogueRetryWrapper.cpp
  retrywrappers/TapeFileCatalogueRetryWrapper.cpp
  retrywrappers/TapePoolRetryCatalogueWrapper.cpp
  retrywrappers/VirtualOrganizationCatalogueRetryWrapper.cpp
  TapeDrivesCatalogueState.cpp
  TapeFileWritten.cpp
  TapeForWriting.cpp
  TapeItemImplementation.cpp
  TapePool.cpp
  SchemaVersion.cpp
)

# COMMON
add_library (ctacatalogue SHARED
  ${CATALOGUE_LIB_SRC_FILES}
)

set_property(TARGET ctacatalogue PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctacatalogue PROPERTY   VERSION "${CTA_LIBVERSION}")

target_compile_definitions(ctacatalogue PRIVATE CTA_ABI_SOVERSION="${CTA_SOVERSION}")

# Keep the build version on plugin registration and validation sources to preserve cache reuse elsewhere.
set_property(SOURCE CatalogueFactoryFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")

install (TARGETS ctacatalogue DESTINATION ${CMAKE_INSTALL_LIBDIR})

target_link_libraries (ctacatalogue
  ctadisk
  ctatelemetry
  ctacommon
  ctapluginmanager
  ctaprotobufconversions
  ctardbms
)

# OCCI
if(CTA_WITH_ORACLE)
  set(CATALOGUE_OCCI_LIB_SRC_FILES
    OracleCatalogueFactory.cpp
    rdbms/oracle/OracleArchiveFileCatalogue.cpp
    rdbms/oracle/OracleCatalogue.cpp
    rdbms/oracle/OracleFileRecycleLogCatalogue.cpp
    rdbms/oracle/OracleLogicalLibraryCatalogue.cpp
    rdbms/oracle/OracleMediaTypeCatalogue.cpp
    rdbms/oracle/OraclePhysicalLibraryCatalogue.cpp
    rdbms/oracle/OracleStorageClassCatalogue.cpp
    rdbms/oracle/OracleTapeCatalogue.cpp
    rdbms/oracle/OracleTapeFileCatalogue.cpp
    rdbms/oracle/OracleTapePoolCatalogue.cpp
    rdbms/oracle/OracleVirtualOrganizationCatalogue.cpp
  )

  add_library (ctacatalogueocci SHARED
    ${CATALOGUE_OCCI_LIB_SRC_FILES})
  set_property(TARGET ctacatalogueocci PROPERTY SOVERSION "${CTA_SOVERSION}")
  set_property(TARGET ctacatalogueocci PROPERTY   VERSION "${CTA_LIBVERSION}")

  set_property(SOURCE OracleCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")

  target_link_libraries (ctacatalogueocci
    ctardbmsocci ctacatalogue
  )

  install(TARGETS ctacatalogueocci DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

# SQLITE - Sqlite file based databases are not supported
set(CATALOGUE_SQLITE_LIB_SRC_FILES
  rdbms/sqlite/SqliteArchiveFileCatalogue.cpp
  rdbms/sqlite/SqliteCatalogue.cpp
  rdbms/sqlite/SqliteFileRecycleLogCatalogue.cpp
  rdbms/sqlite/SqliteLogicalLibraryCatalogue.cpp
  rdbms/sqlite/SqliteMediaTypeCatalogue.cpp
  rdbms/sqlite/SqlitePhysicalLibraryCatalogue.cpp
  rdbms/sqlite/SqliteStorageClassCatalogue.cpp
  rdbms/sqlite/SqliteTapeCatalogue.cpp
  rdbms/sqlite/SqliteTapeFileCatalogue.cpp
  rdbms/sqlite/SqliteTapePoolCatalogue.cpp
  rdbms/sqlite/SqliteVirtualOrganizationCatalogue.cpp
  SchemaCreatingSqliteCatalogue.cpp
)

add_library (ctacataloguesqlite SHARED
  ${CATALOGUE_SQLITE_LIB_SRC_FILES})
set_property(TARGET ctacataloguesqlite PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctacataloguesqlite PROPERTY   VERSION "${CTA_LIBVERSION}")

target_link_libraries (ctacataloguesqlite ctardbmssqlite ctacatalogue ctaschemachecker)

install(TARGETS ctacataloguesqlite DESTINATION ${CMAKE_INSTALL_LIBDIR})

# IN_MEMORY
set(CATALOGUE_IN_MEMORY_LIB_SRC_FILES
  InMemoryCatalogue.cpp
  InMemoryCatalogueFactory.cpp
)

add_library (ctacatalogueinmemory SHARED
  ${CATALOGUE_IN_MEMORY_LIB_SRC_FILES})
set_property(TARGET ctacatalogueinmemory PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctacatalogueinmemory PROPERTY   VERSION "${CTA_LIBVERSION}")

set_property(SOURCE InMemoryCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")
target_link_libraries (ctacatalogueinmemory ctacataloguesqlite)

install(TARGETS ctacatalogueinmemory DESTINATION ${CMAKE_INSTALL_LIBDIR})

# POSTGRES
set(CATALOGUE_POSTGRES_LIB_SRC_FILES
  PostgresqlCatalogueFactory.cpp
  rdbms/postgres/PostgresArchiveFileCatalogue.cpp
  rdbms/postgres/PostgresCatalogue.cpp
  rdbms/postgres/PostgresFileRecycleLogCatalogue.cpp
  rdbms/postgres/PostgresLogicalLibraryCatalogue.cpp
  rdbms/postgres/PostgresMediaTypeCatalogue.cpp
  rdbms/postgres/PostgresPhysicalLibraryCatalogue.cpp
  rdbms/postgres/PostgresStorageClassCatalogue.cpp
  rdbms/postgres/PostgresTapeCatalogue.cpp
  rdbms/postgres/PostgresTapeFileCatalogue.cpp
  rdbms/postgres/PostgresTapePoolCatalogue.cpp
  rdbms/postgres/PostgresVirtualOrganizationCatalogue.cpp
)

add_library (ctacataloguepostgres SHARED
  ${CATALOGUE_POSTGRES_LIB_SRC_FILES})
set_property(TARGET ctacataloguepostgres PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctacataloguepostgres PROPERTY   VERSION "${CTA_LIBVERSION}")

set_property(SOURCE PostgresqlCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")

target_link_libraries (ctacataloguepostgres
  ctardbmspostgres ctacatalogue
)

install(TARGETS ctacataloguepostgres DESTINATION ${CMAKE_INSTALL_LIBDIR})

set(current_schema_version "${CTA_CATALOGUE_SCHEMA_VERSION_MAJOR}.${CTA_CATALOGUE_SCHEMA_VERSION_MINOR}")
file(GLOB schema_versions CONFIGURE_DEPENDS RELATIVE "${CTA_CATALOGUE_SCHEMA_DIR}"
  "${CTA_CATALOGUE_SCHEMA_DIR}/[0-9]*.[0-9]*")
# Include the current version even if CreateAllSchemasSQL.sh has yet to create its <major>.<minor>/ directory.
list(REMOVE_ITEM schema_versions "${current_schema_version}")
list(APPEND schema_versions "${current_schema_version}")

# In lib/schemas/cta-catalogue-schema/, CMake fills in the version in insert_cta_catalogue_version.sql.in.
# CreateAllSchemasSQL.sh combines that SQL with common_catalogue_schema.sql and each database's header and trailer.
# For PostgreSQL it uses postgres_catalogue_schema_header.sql and postgres_catalogue_schema_trailer.sql.
# Use <build>/catalogue/cta-catalogue-schema/postgres_catalogue_schema.sql for the current version.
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

# Depend on the list so removing a version regenerates the header even if the remaining SQL files are unchanged.
set(schema_list "${CMAKE_CURRENT_BINARY_DIR}/catalogue-schemas.txt")
file(GENERATE OUTPUT "${schema_list}" CONTENT "${schema_entries}")

set(schema_header "${CMAKE_CURRENT_BINARY_DIR}/generated/AllCatalogueSchema.hpp")
set(schema_template "${CMAKE_CURRENT_SOURCE_DIR}/AllCatalogueSchema.hpp.in")
set(schema_generator "${PROJECT_SOURCE_DIR}/ci/build/generate_catalogue_schemas.py")
add_custom_command(
  OUTPUT "${schema_header}"
  COMMAND "${Python3_EXECUTABLE}" "${schema_generator}" "${schema_list}" "${schema_template}" "${schema_header}"
  DEPENDS create_all_schemas_SQL ${schema_inputs} "${schema_list}" "${schema_template}" "${schema_generator}"
  VERBATIM
)

add_custom_target(create_all_catalogue_schema_header DEPENDS "${schema_header}")
add_dependencies(cta-generated-headers create_all_catalogue_schema_header)

add_custom_command(
  OUTPUT sqlite_catalogue_schema.cpp postgres_catalogue_schema.cpp
  COMMAND ${CMAKE_COMMAND} -E env "LC_ALL=C" sed 's/^/\ \ \"/' cta-catalogue-schema/sqlite_catalogue_schema.sql | sed 's/$$/\"/' > sqlite_catalogue_schema.cpp
  COMMAND ${CMAKE_COMMAND} -E env "LC_ALL=C" sed 's/^/\ \ \"/' cta-catalogue-schema/postgres_catalogue_schema.sql | sed 's/$$/\"/' > postgres_catalogue_schema.cpp
  DEPENDS
    create_all_schemas_SQL
    ${CMAKE_CURRENT_BINARY_DIR}/cta-catalogue-schema/sqlite_catalogue_schema.sql
    ${CMAKE_CURRENT_BINARY_DIR}/cta-catalogue-schema/postgres_catalogue_schema.sql
)

add_custom_command(
  OUTPUT SqliteCatalogueSchema.cpp PostgresCatalogueSchema.cpp
  COMMAND ${CMAKE_COMMAND} -E env "LC_ALL=C" sed '/CTA_SQL_SCHEMA/r sqlite_catalogue_schema.cpp' ${CMAKE_CURRENT_SOURCE_DIR}/SqliteCatalogueSchema.before_SQL.cpp > SqliteCatalogueSchema.cpp
  COMMAND ${CMAKE_COMMAND} -E env "LC_ALL=C" sed '/CTA_SQL_SCHEMA/r postgres_catalogue_schema.cpp' ${CMAKE_CURRENT_SOURCE_DIR}/PostgresCatalogueSchema.before_SQL.cpp > PostgresCatalogueSchema.cpp
  DEPENDS
    ${CMAKE_CURRENT_SOURCE_DIR}/SqliteCatalogueSchema.before_SQL.cpp sqlite_catalogue_schema.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/PostgresCatalogueSchema.before_SQL.cpp postgres_catalogue_schema.cpp
)

add_custom_target(create_pre_sqlit_and_postgres_catalogue_schema_cpp ALL
  DEPENDS
    ${CMAKE_CURRENT_BINARY_DIR}/PostgresCatalogueSchema.cpp
    ${CMAKE_CURRENT_BINARY_DIR}/SqliteCatalogueSchema.cpp
)

if(CTA_WITH_ORACLE)
  set(ORACLE_SCHEMA_CPP ${CMAKE_CURRENT_BINARY_DIR}/oracle_catalogue_schema.cpp)
  set(ORACLE_CATALOGUE_SCHEMA_CPP ${CMAKE_CURRENT_BINARY_DIR}/OracleCatalogueSchema.cpp)

  add_custom_command(
    OUTPUT ${ORACLE_SCHEMA_CPP}
    COMMAND ${CMAKE_COMMAND} -E env "LC_ALL=C" sed 's/^/\ \ \"/' ${CMAKE_CURRENT_BINARY_DIR}/cta-catalogue-schema/oracle_catalogue_schema.sql | sed 's/$$/\"/' > ${ORACLE_SCHEMA_CPP}
    DEPENDS
      create_all_schemas_SQL
      ${CMAKE_CURRENT_BINARY_DIR}/cta-catalogue-schema/oracle_catalogue_schema.sql
    COMMENT "Creating oracle_catalogue_schema.cpp"
  )

  add_custom_command(
    OUTPUT ${ORACLE_CATALOGUE_SCHEMA_CPP}
    COMMAND ${CMAKE_COMMAND} -E env "LC_ALL=C" sed '/CTA_SQL_SCHEMA/r ${ORACLE_SCHEMA_CPP}' ${CMAKE_CURRENT_SOURCE_DIR}/OracleCatalogueSchema.before_SQL.cpp > ${ORACLE_CATALOGUE_SCHEMA_CPP}
    DEPENDS
      ${ORACLE_SCHEMA_CPP}
      ${CMAKE_CURRENT_SOURCE_DIR}/OracleCatalogueSchema.before_SQL.cpp
    COMMENT "Creating OracleCatalogueSchema.cpp"
  )

  add_custom_target(create_pre_oracle_catalogue_schema_cpp ALL
    DEPENDS
      ${ORACLE_CATALOGUE_SCHEMA_CPP}
  )
endif ()

set(CATALOGUE_MODULES_TESTS_SRC_FILES
  tests/modules/AdminUserCatalogueTest.cpp
  tests/modules/ArchiveFileCatalogueTest.cpp
  tests/modules/ArchiveRouteCatalogueTest.cpp
  tests/modules/DiskInstanceCatalogueTest.cpp
  tests/modules/DiskInstanceSpaceCatalogueTest.cpp
  tests/modules/DiskSystemCatalogueTest.cpp
  tests/modules/DriveStateCatalogueTest.cpp
  tests/modules/FileRecycleLogCatalogueTest.cpp
  tests/modules/LogicalLibraryCatalogueTest.cpp
  tests/modules/MediaTypeCatalogueTest.cpp
  tests/modules/MountPolicyCatalogueTest.cpp
  tests/modules/PhysicalLibraryCatalogueTest.cpp
  tests/modules/RequesterActivityMountRuleTest.cpp
  tests/modules/RequesterGroupMountRuleCatalogueTest.cpp
  tests/modules/RequesterMountRuleTest.cpp
  tests/modules/SchemaCatalogueTest.cpp
  tests/modules/StorageClassCatalogueTest.cpp
  tests/modules/TapeCatalogueTest.cpp
  tests/modules/TapeFileCatalogueTest.cpp
  tests/modules/TapePoolCatalogueTest.cpp
  tests/modules/VirtualOrganizationCatalogueTest.cpp
)

set(IN_MEMORY_CATALOGUE_UNIT_TESTS_LIB_SRC_FILES
  ${CATALOGUE_MODULES_TESTS_SRC_FILES}
  TapeDrivesCatalogueStateTest.cpp
  TapeItemWrittenPointerTest.cpp
  SqliteCatalogueSchema.cpp
  tests/CatalogueTestUtils.cpp
  tests/InMemoryCatalogueTest.cpp
  tests/InMemoryVersionOfCatalogueTest.cpp
)

add_library (ctainmemorycatalogueunittests SHARED
  ${IN_MEMORY_CATALOGUE_UNIT_TESTS_LIB_SRC_FILES})
set_property(TARGET ctainmemorycatalogueunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctainmemorycatalogueunittests PROPERTY   VERSION "${CTA_LIBVERSION}")
# The test "filesWrittenToTape_many_archive_files" is over 1000 lines long and exceeds the variable tracking size limit.
# We switch off this compiler option for this file to avoid compiling it twice.
target_compile_options(ctainmemorycatalogueunittests PRIVATE -fno-var-tracking-assignments)

# GCC 14 LTO reports false string overflows in gMock's EXPECT_CALL diagnostic construction.
# Compile only this test without LTO, preserving overflow diagnostics and LTO for production code.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 14
   AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 15)
  set_property(SOURCE TapeDrivesCatalogueStateTest.cpp APPEND PROPERTY COMPILE_OPTIONS -fno-lto)
endif()

target_link_libraries (ctainmemorycatalogueunittests
  ctacatalogue ctadisk ctacatalogueinmemory)

if(CTA_BUILD_TEST_PACKAGES)
  install (TARGETS ctainmemorycatalogueunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

set (DBCONFIG_CATALOGUE_UNIT_TESTS_LIB_SRC_FILES
  ${CATALOGUE_MODULES_TESTS_SRC_FILES}
  tests/CatalogueTestUtils.cpp
  tests/DbConfigVersionOfCatalogueTest.cpp
)

add_library (ctadbconfigcatalogueunittests SHARED
  ${DBCONFIG_CATALOGUE_UNIT_TESTS_LIB_SRC_FILES})
set_property(TARGET ctadbconfigcatalogueunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctadbconfigcatalogueunittests PROPERTY   VERSION "${CTA_LIBVERSION}")
# The test "filesWrittenToTape_many_archive_files" is over 1000 lines long and exceeds the variable tracking size limit.
# We switch off this compiler option for this file to avoid compiling it twice.
target_compile_options(ctadbconfigcatalogueunittests PRIVATE -fno-var-tracking-assignments)

target_link_libraries (ctadbconfigcatalogueunittests
  ctacatalogue)

if(CTA_BUILD_TEST_PACKAGES)
  install (TARGETS ctadbconfigcatalogueunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

install (FILES cta-catalogue.example.conf
  DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-lib-catalogue/examples
  PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)

set (SCHEMA_CHECKER_LIB_SRC_FILES
  "${schema_header}"
  SQLiteSchemaInserter.cpp
  SchemaSqlStatementsReader.cpp
  SchemaComparer.cpp
  SQLiteSchemaComparer.cpp
  DbToSQLiteStatementTransformer.cpp
  SchemaCheckerResult.cpp
  SchemaChecker.cpp
  DatabaseMetadataGetter.cpp
  CatalogueSchema.cpp
  SqliteCatalogueSchema.cpp
  PostgresCatalogueSchema.cpp
)

if(CTA_WITH_ORACLE)
  set (SCHEMA_CHECKER_LIB_SRC_FILES
    ${SCHEMA_CHECKER_LIB_SRC_FILES}
    OracleCatalogueSchema.cpp)
endif()

add_library (ctaschemachecker SHARED
   ${SCHEMA_CHECKER_LIB_SRC_FILES})

set_property(TARGET ctaschemachecker PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctaschemachecker PROPERTY VERSION "${CTA_LIBVERSION}")

# Record runtime dependencies on the library itself, not only on its executable consumers.
target_link_libraries(ctaschemachecker ctacatalogue ctardbms)

add_dependencies(ctaschemachecker
  create_all_catalogue_schema_header)

install (TARGETS ctaschemachecker DESTINATION ${CMAKE_INSTALL_LIBDIR})
