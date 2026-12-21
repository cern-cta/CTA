/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "catalogue/TapeForWriting.hpp"
#include "catalogue/testing/dummy/DummyCatalogue.hpp"
#include "common/checksum/ChecksumBlob.hpp"
#include "common/dataStructures/VirtualOrganization.hpp"
#include "common/exception/Exception.hpp"
#include "common/log/Logger.hpp"
#include "common/log/StringLogger.hpp"
#include "common/utils/utils.hpp"
#include "scheduler/RetrieveMount.hpp"
#include "scheduler/rdbms/RelationalDB.hpp"
#include "scheduler/rdbms/RelationalDBTest.hpp"
#include "scheduler/rdbms/RelationalDBTestFactory.hpp"
#include "scheduler/rdbms/postgres/Enums.hpp"

#include <list>
#include <memory>
#include <set>
#include <string>

// Shared fixture and queueing helpers, so the suite can be split into topic files rather than one
// ever-growing RelationalDBTest.cpp. Every such file includes this header and defines its own
// TEST_P(RelationalDBTest, ...) cases; RelationalDBTest.cpp alone carries the INSTANTIATE_TEST_CASE_P.

namespace unitTests {

inline const uint32_t DISK_FILE_OWNER_UID = 9751;
inline const uint32_t DISK_FILE_GID = 9752;
inline const std::string s_storageClassName = "TestStorageClass";

cta::common::dataStructures::MountPolicy makeMountPolicy(time_t t);

std::unique_ptr<cta::log::Logger> makeLogger();

// Looks up the REPACK_REQUEST_TRACKING id of the (single) repack request queued for the given VID.
uint64_t getRepackRequestId(cta::RelationalDB& relationalDb, const std::string& vid);

void queueArchiveJob(cta::SchedulerDatabase& db,
                     cta::log::LogContext& lc,
                     uint64_t fileId,
                     const std::string& tapePool,
                     const std::string& suffix,
                     time_t creationTime);

void queueRetrieveJob(cta::SchedulerDatabase& db,
                      cta::log::LogContext& lc,
                      uint64_t archiveFileId,
                      const std::string& vid,
                      const std::string& suffix,
                      time_t creationTime);

// Queues a 2-copy user archive request, both copies routed to the same tape pool so a single
// mount can dispatch both.
void queueMultiCopyArchiveJob(cta::SchedulerDatabase& db,
                              cta::log::LogContext& lc,
                              uint64_t fileId,
                              const std::string& tapePool,
                              const std::string& suffix,
                              time_t creationTime);

// Queues a 3-copy user archive request, all three copies routed to the same tape pool.
void queueTripleCopyArchiveJob(cta::SchedulerDatabase& db,
                               cta::log::LogContext& lc,
                               uint64_t fileId,
                               const std::string& tapePool,
                               const std::string& suffix,
                               time_t creationTime);

/// Inserts a fixture row directly into REPACK_ARCHIVE_PENDING_QUEUE. Driving a repack archive job
/// to this point through the scheduler would need a full tape session.
void insertRepackArchivePendingJob(cta::rdbms::Conn& conn,
                                   uint64_t repackRequestId,
                                   uint64_t archiveFileId,
                                   const std::string& tapePool,
                                   uint64_t sizeInBytes,
                                   uint16_t totalRetries,
                                   uint16_t maxTotalRetries,
                                   uint16_t totalReportRetries,
                                   uint16_t maxReportRetries,
                                   uint16_t copyNb = 1,
                                   uint32_t requestJobCount = 1);

/// Creates a real repack archive mount on destVid for the ArchiveForRepack potential mount of
/// tapePool, which requires a row already queued there, e.g. by insertRepackArchivePendingJob().
std::unique_ptr<cta::SchedulerDatabase::ArchiveMount> createRepackArchiveMount(cta::SchedulerDatabase& db,
                                                                               cta::log::LogContext& lc,
                                                                               const std::string& tapePool,
                                                                               const std::string& destVid);

// Queues a repack request of the given type and returns its REPACK_REQUEST_ID. The repack
// queue tables have a foreign key on REPACK_REQUEST_ID, so the request must exist before the
// insert of a repack job row.
uint64_t queueRepackAndGetId(cta::RelationalDBTestWrapper& db,
                             cta::log::LogContext& lc,
                             const std::string& vid,
                             cta::common::dataStructures::RepackInfo::Type type,
                             const cta::common::dataStructures::MountPolicy& mountPolicy);

// The dead-mount archive cleanup asks the catalogue for the tape copies of a batch before it
// requeues anything. DummyArchiveFileCatalogue throws NotImplementedException for that query, so
// the tests answer it here. An empty answer means "no copy on tape", and every orphan of the batch
// returns to the queue. A test that needs a catalogued copy calls recoverOrphanedArchiveJobs()
// with the confirmed set itself.
class EmptyArchiveFileCatalogue : public cta::catalogue::DummyArchiveFileCatalogue {
public:
  std::list<cta::common::dataStructures::ArchiveFile>
  getArchiveFileByIds([[maybe_unused]] const std::set<uint64_t>& archiveFileIds) const override {
    return {};
  }
};

class SchedulerTestCatalogue : public cta::catalogue::DummyCatalogue {
public:
  SchedulerTestCatalogue() { m_archiveFile = std::make_unique<EmptyArchiveFileCatalogue>(); }
};

/**
* This structure is used to parameterize RelationalDB database tests.
*/
struct RelationalDBTestParams {
  cta::SchedulerDatabaseFactory& dbFactory;

  explicit RelationalDBTestParams(cta::SchedulerDatabaseFactory* dbFactory) : dbFactory(*dbFactory) {}
};  // struct RelationalDBTestParams

/**
 * The RelationalDB database test is a parameterized test.  It takes an
 * RelationalDB database factory as a parameter.
 */
class RelationalDBTest : public ::testing::TestWithParam<RelationalDBTestParams> {
public:
  RelationalDBTest() noexcept {}

  class FailedToGetDatabase : public std::exception {
  public:
    const char* what() const noexcept { return "Failed to get scheduler database"; }
  };

  virtual void SetUp() {
    // We do a deep reference to the member as the C++ compiler requires the function to be
    // already defined if called implicitly.
    const auto& factory = GetParam().dbFactory;
    m_catalogue = std::make_unique<SchedulerTestCatalogue>();
    // Get the PostgresSched DB from the factory.
    auto psdb = factory.create(m_catalogue);
    // Make sure the type of the SchedulerDatabase is correct (it should be an RelationalDBTestWrapper).
    dynamic_cast<cta::RelationalDBTestWrapper*>(psdb.get());
    // We know the cast will not fail, so we can safely do it (otherwise we could leak memory).
    m_db.reset(dynamic_cast<cta::RelationalDBTestWrapper*>(psdb.release()));
  }

  virtual void TearDown() {
    m_db.reset();
    m_catalogue.reset();
  }

  cta::RelationalDBTestWrapper& getDb() {
    cta::RelationalDBTestWrapper* const ptr = m_db.get();
    if (nullptr == ptr) {
      throw FailedToGetDatabase();
    }
    return *ptr;
  }

private:
  // Prevent copying
  RelationalDBTest(const RelationalDBTest&) = delete;

  // Prevent assignment
  RelationalDBTest& operator=(const RelationalDBTest&) = delete;

  std::unique_ptr<cta::RelationalDBTestWrapper> m_db;

  std::unique_ptr<cta::catalogue::Catalogue> m_catalogue;
};  // class RelationalDBTest

}  // namespace unitTests
