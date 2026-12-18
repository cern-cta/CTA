/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "catalogue/InMemoryCatalogueFactory.hpp"
#include "interfaces/AdminUserCatalogueTest.hpp"
#include "interfaces/ArchiveFileCatalogueTest.hpp"
#include "interfaces/ArchiveRouteCatalogueTest.hpp"
#include "interfaces/DiskInstanceCatalogueTest.hpp"
#include "interfaces/DiskInstanceSpaceCatalogueTest.hpp"
#include "interfaces/DiskSystemCatalogueTest.hpp"
#include "interfaces/DriveStateCatalogueTest.hpp"
#include "interfaces/FileRecycleLogCatalogueTest.hpp"
#include "interfaces/LogicalLibraryCatalogueTest.hpp"
#include "interfaces/MediaTypeCatalogueTest.hpp"
#include "interfaces/MountPolicyCatalogueTest.hpp"
#include "interfaces/PhysicalLibraryCatalogueTest.hpp"
#include "interfaces/RequesterActivityMountRuleTest.hpp"
#include "interfaces/RequesterGroupMountRuleCatalogueTest.hpp"
#include "interfaces/RequesterMountRuleTest.hpp"
#include "interfaces/SchemaCatalogueTest.hpp"
#include "interfaces/StorageClassCatalogueTest.hpp"
#include "interfaces/TapeCatalogueTest.hpp"
#include "interfaces/TapeFileCatalogueTest.hpp"
#include "interfaces/TapePoolCatalogueTest.hpp"
#include "interfaces/VirtualOrganizationCatalogueTest.hpp"
#ifdef STDOUT_LOGGING
#include "common/log/StdoutLogger.hpp"
#else
#include "common/log/DummyLogger.hpp"
#endif

namespace unitTests {

namespace {

const uint64_t g_in_memory_CatalogueTest_nbConn = 1;
const uint64_t g_in_memory_nbArchiveFileListingConns = 1;
const uint64_t g_in_memory_maxTriesToConnect = 1;
#ifdef STDOUT_LOGGING
cta::log::StdoutLogger g_in_memory_CatalogueTest_dummyLogger("stdout", "stdout");
#else
cta::log::DummyLogger g_in_memory_CatalogueTest_dummyLogger("dummy", "dummy");
#endif

cta::catalogue::InMemoryCatalogueFactory g_inMemoryCatalogueFactory(g_in_memory_CatalogueTest_dummyLogger,
                                                                    g_in_memory_CatalogueTest_nbConn,
                                                                    g_in_memory_nbArchiveFileListingConns,
                                                                    g_in_memory_maxTriesToConnect);

cta::catalogue::CatalogueFactory* g_inMemoryCatalogueFactoryPtr = &g_inMemoryCatalogueFactory;

}  // anonymous namespace

INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_SchemaTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_AdminUserTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_DiskSystemTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_DiskInstanceTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory,
                        cta_catalogue_DiskInstanceSpaceTest,
                        ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory,
                        cta_catalogue_VirtualOrganizationTest,
                        ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_ArchiveRouteTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_MediaTypeTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_StorageClassTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_TapePoolTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_TapeTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_MountPolicyTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory,
                        cta_catalogue_RequesterActivityMountRuleTest,
                        ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory,
                        cta_catalogue_RequesterMountRuleTest,
                        ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory,
                        cta_catalogue_RequesterGroupMountRuleTest,
                        ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_LogicalLibraryTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_PhysicalLibraryTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_TapeFileTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_FileRecycleLogTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_DriveStateTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));
INSTANTIATE_TEST_CASE_P(InMemory, cta_catalogue_ArchiveFileTest, ::testing::Values(&g_inMemoryCatalogueFactoryPtr));

}  // namespace unitTests
