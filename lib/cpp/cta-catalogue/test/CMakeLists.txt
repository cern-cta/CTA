# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(cta-catalogue-test-support STATIC
  support/catalogue/testing/CatalogueTestUtils.cpp
  support/catalogue/testing/dummy/DummyAdminUserCatalogue.cpp
  support/catalogue/testing/dummy/DummyArchiveFileCatalogue.cpp
  support/catalogue/testing/dummy/DummyArchiveRouteCatalogue.cpp
  support/catalogue/testing/dummy/DummyCatalogue.cpp
  support/catalogue/testing/dummy/DummyDiskInstanceCatalogue.cpp
  support/catalogue/testing/dummy/DummyDiskInstanceSpaceCatalogue.cpp
  support/catalogue/testing/dummy/DummyDiskSystemCatalogue.cpp
  support/catalogue/testing/dummy/DummyDriveConfigCatalogue.cpp
  support/catalogue/testing/dummy/DummyDriveStateCatalogue.cpp
  support/catalogue/testing/dummy/DummyFileRecycleLogCatalogue.cpp
  support/catalogue/testing/dummy/DummyLogicalLibraryCatalogue.cpp
  support/catalogue/testing/dummy/DummyMediaTypeCatalogue.cpp
  support/catalogue/testing/dummy/DummyMountPolicyCatalogue.cpp
  support/catalogue/testing/dummy/DummyRequesterActivityMountRuleCatalogue.cpp
  support/catalogue/testing/dummy/DummyRequesterGroupMountRuleCatalogue.cpp
  support/catalogue/testing/dummy/DummyRequesterMountRuleCatalogue.cpp
  support/catalogue/testing/dummy/DummySchemaCatalogue.cpp
  support/catalogue/testing/dummy/DummyStorageClassCatalogue.cpp
  support/catalogue/testing/dummy/DummyTapeCatalogue.cpp
  support/catalogue/testing/dummy/DummyTapeFileCatalogue.cpp
  support/catalogue/testing/dummy/DummyTapePoolCatalogue.cpp
  support/catalogue/testing/dummy/DummyVirtualOrganizationCatalogue.cpp
)
# Expose shared test helpers under catalogue/testing/ to targets linking this library.
target_include_directories(cta-catalogue-test-support PUBLIC support)
target_link_libraries(cta-catalogue-test-support PUBLIC ctacatalogue)

set(catalogue_interface_tests
  interfaces/AdminUserCatalogueTest.cpp
  interfaces/ArchiveFileCatalogueTest.cpp
  interfaces/ArchiveRouteCatalogueTest.cpp
  interfaces/DiskInstanceCatalogueTest.cpp
  interfaces/DiskInstanceSpaceCatalogueTest.cpp
  interfaces/DiskSystemCatalogueTest.cpp
  interfaces/DriveStateCatalogueTest.cpp
  interfaces/FileRecycleLogCatalogueTest.cpp
  interfaces/LogicalLibraryCatalogueTest.cpp
  interfaces/MediaTypeCatalogueTest.cpp
  interfaces/MountPolicyCatalogueTest.cpp
  interfaces/PhysicalLibraryCatalogueTest.cpp
  interfaces/RequesterActivityMountRuleTest.cpp
  interfaces/RequesterGroupMountRuleCatalogueTest.cpp
  interfaces/RequesterMountRuleTest.cpp
  interfaces/SchemaCatalogueTest.cpp
  interfaces/StorageClassCatalogueTest.cpp
  interfaces/TapeCatalogueTest.cpp
  interfaces/TapeFileCatalogueTest.cpp
  interfaces/TapePoolCatalogueTest.cpp
  interfaces/VirtualOrganizationCatalogueTest.cpp
)

add_library(ctainmemorycatalogueunittests SHARED
  ${catalogue_interface_tests}
  TapeDrivesCatalogueStateTest.cpp
  TapeItemWrittenPointerTest.cpp
  InMemoryCatalogueTest.cpp
  InMemoryCatalogueInterfaceTests.cpp
)
target_link_libraries(ctainmemorycatalogueunittests PRIVATE ctadisk ctacatalogueinmemory)

add_library(ctadbconfigcatalogueunittests SHARED
  ${catalogue_interface_tests}
  DbConfigCatalogueInterfaceTests.cpp
)

foreach(target IN ITEMS ctainmemorycatalogueunittests ctadbconfigcatalogueunittests)
  target_link_libraries(${target} PRIVATE cta-catalogue-test-support)
  set_target_properties(${target} PROPERTIES SOVERSION "${CTA_SOVERSION}" VERSION "${CTA_LIBVERSION}")
  if(CTA_BUILD_TEST_PACKAGES)
    install(TARGETS ${target} DESTINATION ${CMAKE_INSTALL_LIBDIR})
  endif()
endforeach()

# GCC retries compilation without variable tracking for large catalogue tests.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  set_source_files_properties(interfaces/ArchiveFileCatalogueTest.cpp PROPERTIES COMPILE_OPTIONS -fno-var-tracking-assignments)
endif()

# GCC 14 LTO reports false string overflows in gMock's EXPECT_CALL diagnostic construction.
# Compile only this test without LTO, preserving overflow diagnostics and LTO for production code.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 14
   AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 15)
  set_property(SOURCE TapeDrivesCatalogueStateTest.cpp APPEND PROPERTY COMPILE_OPTIONS -fno-lto)
endif()
