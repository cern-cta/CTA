/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#include "disk/DiskSystem.hpp"

#include "catalogue/Catalogue.hpp"
#include "catalogue/InMemoryCatalogue.hpp"
#include "common/dataStructures/SecurityIdentity.hpp"
#include "common/log/DummyLogger.hpp"
#include "common/utils/Regex.hpp"

#include <gtest/gtest.h>

namespace unitTests {

TEST(FreeSpaceQueryTest, parsesExplicitEndpointWithAndWithoutPort) {
  cta::disk::DiskSystem system;
  for (const std::string endpoint : {"host", "host:1094", "[::1]:1094"}) {
    system.diskInstanceSpace.freeSpaceQueryURL = "eos:" + endpoint + ":default";
    EXPECT_EQ(cta::disk::FreeSpaceQueryProtocol::Eos, system.getFreeSpaceQueryProtocol());
    const auto eosQuery = system.parseEosSpaceQuery();
    EXPECT_EQ(endpoint, eosQuery.endpoint);
    EXPECT_EQ("default", eosQuery.space);
  }
}

TEST(FreeSpaceQueryTest, usesConfiguredDiskInstance) {
  cta::disk::DiskSystem system;
  system.diskInstanceSpace.diskInstance = "host:1094";
  system.diskInstanceSpace.freeSpaceQueryURL = "eosSpace:retrieve";
  EXPECT_EQ(cta::disk::FreeSpaceQueryProtocol::EosSpace, system.getFreeSpaceQueryProtocol());
  const auto eosQuery = system.parseEosSpaceQuery();
  EXPECT_EQ("host:1094", eosQuery.endpoint);
  EXPECT_EQ("retrieve", eosQuery.space);
}

TEST(FreeSpaceQueryTest, rejectsMissingEosArgumentsWithoutSkippingTheProtocol) {
  cta::disk::DiskSystem system;
  system.diskInstanceSpace.diskInstance = "host";
  for (const auto* url : {"eos:", "eos:host", "eos::default", "eos:host:", "eos:host::default", "eosSpace:"}) {
    SCOPED_TRACE(url);
    system.diskInstanceSpace.freeSpaceQueryURL = url;
    EXPECT_NE(cta::disk::FreeSpaceQueryProtocol::Unsupported, system.getFreeSpaceQueryProtocol());
    EXPECT_THROW(system.parseEosSpaceQuery(), cta::disk::FreeDiskSpaceException);
  }
  system.diskInstanceSpace.diskInstance.clear();
  system.diskInstanceSpace.freeSpaceQueryURL = "eosSpace:default";
  EXPECT_THROW(system.parseEosSpaceQuery(), cta::disk::FreeDiskSpaceException);
}

TEST(FreeSpaceQueryTest, rejectsConstantAsEosQuery) {
  cta::disk::DiskSystem system;
  system.diskInstanceSpace.freeSpaceQueryURL = "constantFreeSpace:0";
  EXPECT_EQ(cta::disk::FreeSpaceQueryProtocol::ConstantFreeSpace, system.getFreeSpaceQueryProtocol());
  EXPECT_THROW(system.parseEosSpaceQuery(), cta::disk::FreeDiskSpaceException);
}

TEST(FreeSpaceQueryTest, identifiesUnsupportedProtocols) {
  cta::disk::DiskSystem system;
  for (const auto* url : {"eos", "unknown:default"}) {
    system.diskInstanceSpace.freeSpaceQueryURL = url;
    EXPECT_EQ(cta::disk::FreeSpaceQueryProtocol::Unsupported, system.getFreeSpaceQueryProtocol());
    EXPECT_THROW(system.parseEosSpaceQuery(), cta::disk::FreeDiskSpaceException);
  }
}

class DiskSystemTest : public ::testing::Test {
public:
  DiskSystemTest() : m_dummyLog("dummy", "dummy") {}

  virtual ~DiskSystemTest() {}

  class FailedToGetCatalogue : public std::exception {
  public:
    const char* what() const noexcept { return "Failed to get catalogue"; }
  };

  virtual void SetUp() {
    const uint64_t nbConns = 1;
    const uint64_t nbArchiveFileListingConns = 1;
    //m_catalogue = std::make_unique<catalogue::SchemaCreatingSqliteCatalogue>(m_tempSqliteFile.path(), nbConns);
    m_catalogue = std::make_unique<cta::catalogue::InMemoryCatalogue>(m_dummyLog, nbConns, nbArchiveFileListingConns);
    m_cliId.host = "host";
    m_cliId.username = "userName";
    insertDiskSystemSpinner();
    insertDiskSystemDefault();
  }

  virtual void TearDown() { m_catalogue.reset(); }

  cta::catalogue::Catalogue& getCatalogue() {
    cta::catalogue::Catalogue* const ptr = m_catalogue.get();
    if (nullptr == ptr) {
      throw FailedToGetCatalogue();
    }
    return *ptr;
  }

protected:
  cta::log::DummyLogger m_dummyLog;
  std::unique_ptr<cta::catalogue::Catalogue> m_catalogue;
  cta::common::dataStructures::SecurityIdentity m_cliId;
  cta::disk::DiskSystem m_diskSystemSpinner;
  cta::disk::DiskSystem m_diskSystemDefault;

private:
  void insertDiskSystemSpinner() {
    auto& catalogue = getCatalogue();

    // create disk instance
    std::string diskInstanceName = "DiskInstanceNameSpinner";
    std::string diskInstanceComment = "Comment";
    catalogue.DiskInstance()->createDiskInstance(m_cliId, diskInstanceName, diskInstanceComment);
    // create disk instance space
    std::string diskInstanceSpaceName = "DiskInstanceSpaceSpinner";
    std::string freeSpaceQueryURL = "eos:ctaeos:spinners";
    uint64_t refrestInterval = 1;
    std::string diskInstanceSpaceComment = "Comment";
    catalogue.DiskInstanceSpace()->createDiskInstanceSpace(m_cliId,
                                                           diskInstanceSpaceName,
                                                           diskInstanceName,
                                                           freeSpaceQueryURL,
                                                           refrestInterval,
                                                           diskInstanceSpaceComment);

    m_diskSystemSpinner.name = "DiskSystemNameSpinner";
    m_diskSystemSpinner.fileRegexp =
      "root://ctaeos.archiveretrieve-1215709git0e38ccd0-xi98.svc.cluster.local//eos/ctaeos/cta(.*)eos.space=spinners";
    m_diskSystemSpinner.targetedFreeSpace = 1;
    m_diskSystemSpinner.sleepTime = 1;
    m_diskSystemSpinner.comment = "Comment";

    catalogue.DiskSystem()->createDiskSystem(m_cliId,
                                             m_diskSystemSpinner.name,
                                             diskInstanceName,
                                             diskInstanceSpaceName,
                                             m_diskSystemSpinner.fileRegexp,
                                             m_diskSystemSpinner.targetedFreeSpace,
                                             m_diskSystemSpinner.sleepTime,
                                             m_diskSystemSpinner.comment);
  }

  void insertDiskSystemDefault() {
    auto& catalogue = getCatalogue();
    // create disk instance
    std::string diskInstanceName = "ctaeos";
    std::string diskInstanceComment = "Comment";
    catalogue.DiskInstance()->createDiskInstance(m_cliId, diskInstanceName, diskInstanceComment);
    // create disk instance space
    std::string diskInstanceSpaceName = "DiskInstanceSpaceDefault";
    std::string freeSpaceQueryURL = "eosSpace:default";
    uint64_t refrestInterval = 1;
    std::string diskInstanceSpaceComment = "Comment";
    catalogue.DiskInstanceSpace()->createDiskInstanceSpace(m_cliId,
                                                           diskInstanceSpaceName,
                                                           diskInstanceName,
                                                           freeSpaceQueryURL,
                                                           refrestInterval,
                                                           diskInstanceSpaceComment);
    // create disk system
    m_diskSystemDefault.name = "DiskSystemNameDefault";
    m_diskSystemDefault.fileRegexp =
      "root://ctaeos.archiveretrieve-1215709git0e38ccd0-xi98.svc.cluster.local//eos/ctaeos/cta(.*)eos.space=default";
    m_diskSystemDefault.targetedFreeSpace = 1;
    m_diskSystemDefault.sleepTime = 1;
    m_diskSystemDefault.comment = "Comment";

    catalogue.DiskSystem()->createDiskSystem(m_cliId,
                                             m_diskSystemDefault.name,
                                             diskInstanceName,
                                             diskInstanceSpaceName,
                                             m_diskSystemDefault.fileRegexp,
                                             m_diskSystemDefault.targetedFreeSpace,
                                             m_diskSystemDefault.sleepTime,
                                             m_diskSystemDefault.comment);
  }
};

TEST_F(DiskSystemTest, getDSNameWithFileDstURLFromEOS) {
  auto& catalogue = getCatalogue();

  auto allDiskSystem = catalogue.DiskSystem()->getAllDiskSystems();

  std::string dstURL = "root://ctaeos.archiveretrieve-1215709git0e38ccd0-xi98.svc.cluster.local//eos/ctaeos/cta/"
                       "54065a67-a3ea-4a44-b213-6f6a6f4e2cf4?eos.lfn=fxid:7&eos.ruid=0&eos.rgid=0&eos.injection=1&eos."
                       "workflow=retrieve_written&eos.space=spinners&toto=5";

  ASSERT_EQ(m_diskSystemSpinner.name, allDiskSystem.getDSName(dstURL));

  dstURL = "root://ctaeos.archiveretrieve-1215709git0e38ccd0-xi98.svc.cluster.local//eos/ctaeos/cta/"
           "54065a67-a3ea-4a44-b213-6f6a6f4e2cf4?eos.lfn=fxid:7&eos.ruid=0&eos.rgid=0&eos.injection=1&eos.workflow="
           "retrieve_written&eos.space=default";

  ASSERT_EQ(m_diskSystemDefault.name, allDiskSystem.getDSName(dstURL));

  dstURL = "root://ctaeos.archiveretrieve-1215709git0e38ccd0-xi98.svc.cluster.local//eos/ctaeos/cta/"
           "54065a67-a3ea-4a44-b213-6f6a6f4e2cf4?eos.lfn=fxid:7&eos.ruid=0&eos.rgid=0&eos.injection=1&eos.workflow="
           "retrieve_written";

  ASSERT_THROW(allDiskSystem.getDSName(dstURL), std::out_of_range);
}

TEST_F(DiskSystemTest, validatesConstantByteCount) {
  auto& catalogue = getCatalogue();
  auto systems = catalogue.DiskSystem()->getAllDiskSystems();
  auto& system = systems.front();
  cta::disk::DiskSystemFreeSpaceList freeSpace(systems);
  for (const auto* value : {"", "-1", "12x", "18446744073709551616"}) {
    SCOPED_TRACE(value);
    system.diskInstanceSpace.freeSpaceQueryURL = std::string("constantFreeSpace:") + value;
    EXPECT_THROW(freeSpace.fetchDiskSystemFreeSpace({system.name}, catalogue),
                 cta::disk::DiskSystemFreeSpaceListException);
  }
  system.diskInstanceSpace.freeSpaceQueryURL = "constantFreeSpace:0";
  freeSpace.fetchDiskSystemFreeSpace({system.name}, catalogue);
  EXPECT_EQ(0u, freeSpace.at(system.name).freeSpace);
}

TEST_F(DiskSystemTest, fetchDiskSystemFreeSpace) {
  auto& catalogue = getCatalogue();
  // create disk instance
  std::string diskInstanceName = "DiskInstanceNameConstantFreeSpace";
  std::string diskInstanceComment = "Comment";
  catalogue.DiskInstance()->createDiskInstance(m_cliId, diskInstanceName, diskInstanceComment);
  // create disk instance space
  std::string diskInstanceSpaceName = "DiskInstanceSpaceConstantFreeSpace";
  std::string freeSpaceQueryURL = "constantFreeSpace:200";
  uint64_t refrestInterval = 1;
  std::string diskInstanceSpaceComment = "Comment";
  catalogue.DiskInstanceSpace()->createDiskInstanceSpace(m_cliId,
                                                         diskInstanceSpaceName,
                                                         diskInstanceName,
                                                         freeSpaceQueryURL,
                                                         refrestInterval,
                                                         diskInstanceSpaceComment);
  // create disk system
  cta::disk::DiskSystem constantFreeSpaceDiskSystem;

  constantFreeSpaceDiskSystem.name = "ConstantFreeSpaceDiskSystem";
  constantFreeSpaceDiskSystem.fileRegexp = "/home/test/buffer";
  constantFreeSpaceDiskSystem.targetedFreeSpace = 1;
  constantFreeSpaceDiskSystem.sleepTime = 1;
  constantFreeSpaceDiskSystem.comment = "Comment";

  catalogue.DiskSystem()->createDiskSystem(m_cliId,
                                           constantFreeSpaceDiskSystem.name,
                                           diskInstanceName,
                                           diskInstanceSpaceName,
                                           constantFreeSpaceDiskSystem.fileRegexp,
                                           constantFreeSpaceDiskSystem.targetedFreeSpace,
                                           constantFreeSpaceDiskSystem.sleepTime,
                                           constantFreeSpaceDiskSystem.comment);

  auto allDiskSystem = catalogue.DiskSystem()->getAllDiskSystems();

  // Fail during query parsing so these error cases do not depend on a reachable EOS instance.
  for (auto& diskSystem : allDiskSystem) {
    if (diskSystem.name == m_diskSystemDefault.name) {
      diskSystem.diskInstanceSpace.freeSpaceQueryURL = "constantFreeSpace:invalid";
    } else if (diskSystem.name == m_diskSystemSpinner.name) {
      diskSystem.diskInstanceSpace.freeSpaceQueryURL = "eos:missing-space";
    }
  }

  cta::disk::DiskSystemFreeSpaceList diskSystemFreeSpaceList(allDiskSystem);
  std::set<std::string> diskSystemsToFetch {"DiskSystemNotExists"};
  ASSERT_THROW(diskSystemFreeSpaceList.fetchDiskSystemFreeSpace(diskSystemsToFetch, catalogue), std::exception);

  diskSystemsToFetch.clear();
  diskSystemsToFetch.insert(m_diskSystemSpinner.name);
  diskSystemsToFetch.insert(m_diskSystemDefault.name);

  try {
    diskSystemFreeSpaceList.fetchDiskSystemFreeSpace(diskSystemsToFetch, catalogue);
    ASSERT_TRUE(false);
  } catch (const cta::disk::DiskSystemFreeSpaceListException& ex) {
    ASSERT_EQ(2, ex.m_failedDiskSystems.size());
  }

  diskSystemsToFetch.insert(constantFreeSpaceDiskSystem.name);
  try {
    diskSystemFreeSpaceList.fetchDiskSystemFreeSpace(diskSystemsToFetch, catalogue);
    ASSERT_TRUE(false);
  } catch (const cta::disk::DiskSystemFreeSpaceListException& ex) {
    ASSERT_EQ(2, ex.m_failedDiskSystems.size());
  }
  ASSERT_EQ(200, diskSystemFreeSpaceList.at(constantFreeSpaceDiskSystem.name).freeSpace);
  const auto refreshed = catalogue.DiskSystem()->getAllDiskSystems();
  EXPECT_EQ(0u, refreshed.at(m_diskSystemDefault.name).diskInstanceSpace.lastRefreshTime);
  EXPECT_EQ(0u, refreshed.at(m_diskSystemSpinner.name).diskInstanceSpace.lastRefreshTime);
  EXPECT_GT(refreshed.at(constantFreeSpaceDiskSystem.name).diskInstanceSpace.lastRefreshTime, 0u);
}
}  // namespace unitTests
