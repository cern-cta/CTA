# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

include_directories (${PostgreSQL_INCLUDE_DIRS})

if(CTA_WITH_ORACLE)
  include_directories (${ORACLE-INSTANTCLIENT_INCLUDE_DIRS})
  add_compile_definitions(SUPPORT_OCCI)
endif ()

add_compile_options(-Wshadow)

# ctadisk uses the catalogue interfaces, and ctacatalogue links ctadisk.
add_library(cta-catalogue-headers INTERFACE)
add_public_headers(cta-catalogue-headers)

set(CATALOGUE_LIB_SRC_FILES
  src/ArchiveFileRow.cpp
  src/ArchiveFileRowWithoutTimestamps.cpp
  src/CatalogueFactoryFactory.cpp
  src/CmdLineTool.cpp
  src/dummy/DummyAdminUserCatalogue.cpp
  src/dummy/DummyArchiveFileCatalogue.cpp
  src/dummy/DummyArchiveRouteCatalogue.cpp
  src/dummy/DummyCatalogue.cpp
  src/dummy/DummyDiskInstanceCatalogue.cpp
  src/dummy/DummyDiskInstanceSpaceCatalogue.cpp
  src/dummy/DummyDiskSystemCatalogue.cpp
  src/dummy/DummyDriveConfigCatalogue.cpp
  src/dummy/DummyDriveStateCatalogue.cpp
  src/dummy/DummyFileRecycleLogCatalogue.cpp
  src/dummy/DummyLogicalLibraryCatalogue.cpp
  src/dummy/DummyMediaTypeCatalogue.cpp
  src/dummy/DummyMountPolicyCatalogue.cpp
  src/dummy/DummyRequesterActivityMountRuleCatalogue.cpp
  src/dummy/DummyRequesterGroupMountRuleCatalogue.cpp
  src/dummy/DummyRequesterMountRuleCatalogue.cpp
  src/dummy/DummySchemaCatalogue.cpp
  src/dummy/DummyStorageClassCatalogue.cpp
  src/dummy/DummyTapeCatalogue.cpp
  src/dummy/DummyTapeFileCatalogue.cpp
  src/dummy/DummyTapePoolCatalogue.cpp
  src/dummy/DummyVirtualOrganizationCatalogue.cpp
  src/rdbms/RdbmsAdminUserCatalogue.cpp
  src/rdbms/RdbmsArchiveFileCatalogue.cpp
  src/rdbms/RdbmsArchiveRouteCatalogue.cpp
  src/rdbms/RdbmsCatalogue.cpp
  src/rdbms/RdbmsCatalogueGetArchiveFilesForRepackItor.cpp
  src/rdbms/RdbmsCatalogueGetArchiveFilesItor.cpp
  src/rdbms/RdbmsCatalogueGetFileRecycleLogItor.cpp
  src/rdbms/RdbmsCatalogueGetTapesItor.cpp
  src/rdbms/RdbmsCatalogueTapeContentsItor.cpp
  src/rdbms/RdbmsCatalogueUtils.cpp
  src/rdbms/RdbmsDiskInstanceCatalogue.cpp
  src/rdbms/RdbmsDiskInstanceSpaceCatalogue.cpp
  src/rdbms/RdbmsDiskSystemCatalogue.cpp
  src/rdbms/RdbmsDriveConfigCatalogue.cpp
  src/rdbms/RdbmsDriveStateCatalogue.cpp
  src/rdbms/RdbmsFileRecycleLogCatalogue.cpp
  src/rdbms/RdbmsLogicalLibraryCatalogue.cpp
  src/rdbms/RdbmsMediaTypeCatalogue.cpp
  src/rdbms/RdbmsMountPolicyCatalogue.cpp
  src/rdbms/RdbmsPhysicalLibraryCatalogue.cpp
  src/rdbms/RdbmsRequesterActivityMountRuleCatalogue.cpp
  src/rdbms/RdbmsRequesterGroupMountRuleCatalogue.cpp
  src/rdbms/RdbmsRequesterMountRuleCatalogue.cpp
  src/rdbms/RdbmsSchemaCatalogue.cpp
  src/rdbms/RdbmsStorageClassCatalogue.cpp
  src/rdbms/RdbmsTapeCatalogue.cpp
  src/rdbms/RdbmsTapeFileCatalogue.cpp
  src/rdbms/RdbmsTapePoolCatalogue.cpp
  src/rdbms/RdbmsVirtualOrganizationCatalogue.cpp
  src/retrywrappers/AdminUserCatalogueRetryWrapper.cpp
  src/retrywrappers/ArchiveFileCatalogueRetryWrapper.cpp
  src/retrywrappers/ArchiveRouteCatalogueRetryWrapper.cpp
  src/retrywrappers/CatalogueRetryWrapper.cpp
  src/retrywrappers/DiskInstanceCatalogueRetryWrapper.cpp
  src/retrywrappers/DiskInstanceSpaceCatalogueRetryWrapper.cpp
  src/retrywrappers/DiskSystemCatalogueRetryWrapper.cpp
  src/retrywrappers/DriveConfigCatalogueRetryWrapper.cpp
  src/retrywrappers/DriveStateCatalogueRetryWrapper.cpp
  src/retrywrappers/FileRecycleLogCatalogueRetryWrapper.cpp
  src/retrywrappers/LogicalLibraryCatalogueRetryWrapper.cpp
  src/retrywrappers/MediaTypeCatalogueRetryWrapper.cpp
  src/retrywrappers/MountPolicyCatalogueRetryWrapper.cpp
  src/retrywrappers/PhysicalLibraryCatalogueRetryWrapper.cpp
  src/retrywrappers/RequesterActivityMountRuleCatalogueRetryWrapper.cpp
  src/retrywrappers/RequesterGroupMountRuleCatalogueRetryWrapper.cpp
  src/retrywrappers/RequesterMountRuleCatalogueRetryWrapper.cpp
  src/retrywrappers/SchemaCatalogueRetryWrapper.cpp
  src/retrywrappers/StorageClassCatalogueRetryWrapper.cpp
  src/retrywrappers/TapeCatalogueRetryWrapper.cpp
  src/retrywrappers/TapeFileCatalogueRetryWrapper.cpp
  src/retrywrappers/TapePoolRetryCatalogueWrapper.cpp
  src/retrywrappers/VirtualOrganizationCatalogueRetryWrapper.cpp
  src/TapeDrivesCatalogueState.cpp
  src/TapeFileWritten.cpp
  src/TapeForWriting.cpp
  src/TapeItemImplementation.cpp
  src/TapePool.cpp
  src/SchemaVersion.cpp
)

# COMMON
add_library (ctacatalogue SHARED
  ${CATALOGUE_LIB_SRC_FILES}
)

add_subdirectory(src/schema)

set_property(TARGET ctacatalogue PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctacatalogue PROPERTY   VERSION "${CTA_LIBVERSION}")

target_compile_definitions(ctacatalogue PRIVATE CTA_ABI_SOVERSION="${CTA_SOVERSION}")

# Keep the build version on plugin registration and validation sources to preserve cache reuse elsewhere.
set_property(SOURCE src/CatalogueFactoryFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")

install (TARGETS ctacatalogue DESTINATION ${CMAKE_INSTALL_LIBDIR})

target_link_libraries (ctacatalogue
  cta-catalogue-headers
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
    src/OracleCatalogueFactory.cpp
    src/rdbms/oracle/OracleArchiveFileCatalogue.cpp
    src/rdbms/oracle/OracleCatalogue.cpp
    src/rdbms/oracle/OracleFileRecycleLogCatalogue.cpp
    src/rdbms/oracle/OracleLogicalLibraryCatalogue.cpp
    src/rdbms/oracle/OracleMediaTypeCatalogue.cpp
    src/rdbms/oracle/OraclePhysicalLibraryCatalogue.cpp
    src/rdbms/oracle/OracleStorageClassCatalogue.cpp
    src/rdbms/oracle/OracleTapeCatalogue.cpp
    src/rdbms/oracle/OracleTapeFileCatalogue.cpp
    src/rdbms/oracle/OracleTapePoolCatalogue.cpp
    src/rdbms/oracle/OracleVirtualOrganizationCatalogue.cpp
  )

  add_library (ctacatalogueocci SHARED
    ${CATALOGUE_OCCI_LIB_SRC_FILES})
  set_property(TARGET ctacatalogueocci PROPERTY SOVERSION "${CTA_SOVERSION}")
  set_property(TARGET ctacatalogueocci PROPERTY   VERSION "${CTA_LIBVERSION}")

  set_property(SOURCE src/OracleCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")

  target_link_libraries (ctacatalogueocci
    ctardbmsocci ctacatalogue
  )

  install(TARGETS ctacatalogueocci DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

# SQLITE - Sqlite file based databases are not supported
set(CATALOGUE_SQLITE_LIB_SRC_FILES
  src/rdbms/sqlite/SqliteArchiveFileCatalogue.cpp
  src/rdbms/sqlite/SqliteCatalogue.cpp
  src/rdbms/sqlite/SqliteFileRecycleLogCatalogue.cpp
  src/rdbms/sqlite/SqliteLogicalLibraryCatalogue.cpp
  src/rdbms/sqlite/SqliteMediaTypeCatalogue.cpp
  src/rdbms/sqlite/SqlitePhysicalLibraryCatalogue.cpp
  src/rdbms/sqlite/SqliteStorageClassCatalogue.cpp
  src/rdbms/sqlite/SqliteTapeCatalogue.cpp
  src/rdbms/sqlite/SqliteTapeFileCatalogue.cpp
  src/rdbms/sqlite/SqliteTapePoolCatalogue.cpp
  src/rdbms/sqlite/SqliteVirtualOrganizationCatalogue.cpp
)

add_library (ctacataloguesqlite SHARED
  ${CATALOGUE_SQLITE_LIB_SRC_FILES})
set_property(TARGET ctacataloguesqlite PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctacataloguesqlite PROPERTY   VERSION "${CTA_LIBVERSION}")

target_link_libraries (ctacataloguesqlite ctardbmssqlite ctacatalogue)

install(TARGETS ctacataloguesqlite DESTINATION ${CMAKE_INSTALL_LIBDIR})

# IN_MEMORY
set(CATALOGUE_IN_MEMORY_LIB_SRC_FILES
  src/InMemoryCatalogue.cpp
  src/SchemaCreatingSqliteCatalogue.cpp
  src/InMemoryCatalogueFactory.cpp
)

add_library (ctacatalogueinmemory SHARED
  ${CATALOGUE_IN_MEMORY_LIB_SRC_FILES})
set_property(TARGET ctacatalogueinmemory PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctacatalogueinmemory PROPERTY   VERSION "${CTA_LIBVERSION}")

set_property(SOURCE src/InMemoryCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")
target_link_libraries(ctacatalogueinmemory PUBLIC ctacataloguesqlite PRIVATE cta-embedded-catalogue-schema)

install(TARGETS ctacatalogueinmemory DESTINATION ${CMAKE_INSTALL_LIBDIR})

# POSTGRES
set(CATALOGUE_POSTGRES_LIB_SRC_FILES
  src/PostgresqlCatalogueFactory.cpp
  src/rdbms/postgres/PostgresArchiveFileCatalogue.cpp
  src/rdbms/postgres/PostgresCatalogue.cpp
  src/rdbms/postgres/PostgresFileRecycleLogCatalogue.cpp
  src/rdbms/postgres/PostgresLogicalLibraryCatalogue.cpp
  src/rdbms/postgres/PostgresMediaTypeCatalogue.cpp
  src/rdbms/postgres/PostgresPhysicalLibraryCatalogue.cpp
  src/rdbms/postgres/PostgresStorageClassCatalogue.cpp
  src/rdbms/postgres/PostgresTapeCatalogue.cpp
  src/rdbms/postgres/PostgresTapeFileCatalogue.cpp
  src/rdbms/postgres/PostgresTapePoolCatalogue.cpp
  src/rdbms/postgres/PostgresVirtualOrganizationCatalogue.cpp
)

add_library (ctacataloguepostgres SHARED
  ${CATALOGUE_POSTGRES_LIB_SRC_FILES})
set_property(TARGET ctacataloguepostgres PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctacataloguepostgres PROPERTY   VERSION "${CTA_LIBVERSION}")

set_property(SOURCE src/PostgresqlCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")

target_link_libraries (ctacataloguepostgres
  ctardbmspostgres ctacatalogue
)

install(TARGETS ctacataloguepostgres DESTINATION ${CMAKE_INSTALL_LIBDIR})

set(CATALOGUE_MODULES_TESTS_SRC_FILES
  test/modules/AdminUserCatalogueTest.cpp
  test/modules/ArchiveFileCatalogueTest.cpp
  test/modules/ArchiveRouteCatalogueTest.cpp
  test/modules/DiskInstanceCatalogueTest.cpp
  test/modules/DiskInstanceSpaceCatalogueTest.cpp
  test/modules/DiskSystemCatalogueTest.cpp
  test/modules/DriveStateCatalogueTest.cpp
  test/modules/FileRecycleLogCatalogueTest.cpp
  test/modules/LogicalLibraryCatalogueTest.cpp
  test/modules/MediaTypeCatalogueTest.cpp
  test/modules/MountPolicyCatalogueTest.cpp
  test/modules/PhysicalLibraryCatalogueTest.cpp
  test/modules/RequesterActivityMountRuleTest.cpp
  test/modules/RequesterGroupMountRuleCatalogueTest.cpp
  test/modules/RequesterMountRuleTest.cpp
  test/modules/SchemaCatalogueTest.cpp
  test/modules/StorageClassCatalogueTest.cpp
  test/modules/TapeCatalogueTest.cpp
  test/modules/TapeFileCatalogueTest.cpp
  test/modules/TapePoolCatalogueTest.cpp
  test/modules/VirtualOrganizationCatalogueTest.cpp
)

set(IN_MEMORY_CATALOGUE_UNIT_TESTS_LIB_SRC_FILES
  ${CATALOGUE_MODULES_TESTS_SRC_FILES}
  test/TapeDrivesCatalogueStateTest.cpp
  test/TapeItemWrittenPointerTest.cpp
  test/CatalogueTestUtils.cpp
  test/InMemoryCatalogueTest.cpp
  test/InMemoryVersionOfCatalogueTest.cpp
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
  set_property(SOURCE test/TapeDrivesCatalogueStateTest.cpp APPEND PROPERTY COMPILE_OPTIONS -fno-lto)
endif()

target_include_directories(ctainmemorycatalogueunittests PRIVATE test/include)
target_link_libraries (ctainmemorycatalogueunittests
  ctacatalogue ctadisk ctacatalogueinmemory)

if(CTA_BUILD_TEST_PACKAGES)
  install (TARGETS ctainmemorycatalogueunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

set (DBCONFIG_CATALOGUE_UNIT_TESTS_LIB_SRC_FILES
  ${CATALOGUE_MODULES_TESTS_SRC_FILES}
  test/CatalogueTestUtils.cpp
  test/DbConfigVersionOfCatalogueTest.cpp
)

add_library (ctadbconfigcatalogueunittests SHARED
  ${DBCONFIG_CATALOGUE_UNIT_TESTS_LIB_SRC_FILES})
set_property(TARGET ctadbconfigcatalogueunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctadbconfigcatalogueunittests PROPERTY   VERSION "${CTA_LIBVERSION}")
# The test "filesWrittenToTape_many_archive_files" is over 1000 lines long and exceeds the variable tracking size limit.
# We switch off this compiler option for this file to avoid compiling it twice.
target_compile_options(ctadbconfigcatalogueunittests PRIVATE -fno-var-tracking-assignments)

target_include_directories(ctadbconfigcatalogueunittests PRIVATE test/include)
target_link_libraries (ctadbconfigcatalogueunittests
  ctacatalogue)

if(CTA_BUILD_TEST_PACKAGES)
  install (TARGETS ctadbconfigcatalogueunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

install (FILES cta-catalogue.example.conf
  DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-lib-catalogue/examples
  PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
