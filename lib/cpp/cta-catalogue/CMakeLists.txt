# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_compile_options(-Wshadow)

# Give ctadisk access to catalogue headers without a circular library dependency:
# ctacatalogue already links ctadisk.
add_library(cta-catalogue-headers INTERFACE)
add_public_headers(cta-catalogue-headers)

add_library(ctacatalogue SHARED
  src/ArchiveFileRow.cpp
  src/ArchiveFileRowWithoutTimestamps.cpp
  src/CatalogueFactoryFactory.cpp
  src/CmdLineTool.cpp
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

target_link_libraries(ctacatalogue PUBLIC
  cta-catalogue-headers
  ctadisk
  ctatelemetry
  ctacommon
  ctapluginmanager
  ctaprotobufconversions
  ctardbms
)

target_compile_definitions(ctacatalogue PRIVATE CTA_ABI_SOVERSION="${CTA_SOVERSION}")

# Only plugin registration and version checks need recompiling when the build version changes.
set_property(SOURCE src/CatalogueFactoryFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")

add_subdirectory(src/rdbms/postgres)
add_subdirectory(src/rdbms/sqlite)
add_subdirectory(src/rdbms/inmemory)
set(catalogue_libraries ctacatalogue ctacataloguepostgres ctacataloguesqlite ctacatalogueinmemory)
if(CTA_WITH_ORACLE)
  target_compile_definitions(ctacatalogue PRIVATE SUPPORT_OCCI)
  add_subdirectory(src/rdbms/oracle)
  list(APPEND catalogue_libraries ctacatalogueocci)
endif()

# Keep the plugins beside ctacatalogue for loading by name from the build tree.
set_target_properties(${catalogue_libraries} PROPERTIES
  LIBRARY_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
  VERSION "${CTA_LIBVERSION}"
  SOVERSION "${CTA_SOVERSION}"
)
install(TARGETS ${catalogue_libraries} DESTINATION ${CMAKE_INSTALL_LIBDIR})

add_subdirectory(src/schema)
add_subdirectory(test)

install(FILES cta-catalogue.example.conf
  DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-lib-catalogue/examples
  PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
