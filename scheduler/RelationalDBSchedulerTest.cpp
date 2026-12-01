/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "catalogue/CreateMountPolicyAttributes.hpp"
#include "catalogue/CreateTapeAttributes.hpp"
#include "catalogue/InMemoryCatalogue.hpp"
#include "catalogue/MediaType.hpp"
#include "catalogue/SchemaCreatingSqliteCatalogue.hpp"
#include "catalogue/TapeFileWritten.hpp"
#include "catalogue/TapeItemWrittenPointer.hpp"
#include "catalogue/tests/CatalogueTestUtils.hpp"
#include "common/dataStructures/DiskInstance.hpp"
#include "common/dataStructures/JobQueueType.hpp"
#include "common/dataStructures/LogicalLibrary.hpp"
#include "common/dataStructures/PhysicalLibrary.hpp"
#include "common/dataStructures/RequesterMountRule.hpp"
#include "common/exception/NoSuchObject.hpp"
#include "common/log/DummyLogger.hpp"
#include "common/log/StringLogger.hpp"
#include "common/utils/Base64.hpp"
#include "common/utils/Timer.hpp"
#include "scheduler/ArchiveMount.hpp"
#include "scheduler/DiskReport.hpp"
#include "scheduler/LogicalLibrary.hpp"
#include "scheduler/RetrieveMount.hpp"
#include "scheduler/Scheduler.hpp"
#include "scheduler/SchedulerDatabase.hpp"
#include "scheduler/SchedulerDatabaseFactory.hpp"
#include "scheduler/TapeMount.hpp"
#include "taped/session/archive/MigrationReportPacker.hpp"
#include "taped/session/retrieve/RecallReportPacker.hpp"
#include "tests/support/TempDirectory.hpp"
#include "tests/support/TempFile.hpp"
#include "tests/support/TestsCompileTimeSwitches.hpp"

#include <algorithm>
#include <atomic>
#include <bits/unique_ptr.h>
#include <chrono>
#include <exception>
#include <fstream>
#include <gtest/gtest.h>
#include <memory>
#include <regex>
#include <thread>
#include <utility>

#ifdef CTA_PGSCHED
#include "scheduler/batching/FrontendBatchingLayer.hpp"
#include "scheduler/rdbms/RelationalDBTestFactory.hpp"
#include "scheduler/rdbms/postgres/Enums.hpp"
#endif

#ifdef STDOUT_LOGGING
#include "common/log/StdoutLogger.hpp"
#endif

namespace unitTests {

const uint32_t CMS_USER = 9751;
const uint32_t GROUP_2 = 9752;
const uint32_t PUBLIC_OWNER_UID = 9753;
const uint32_t PUBLIC_GID = 9754;

namespace {

/**
 * This structure is used to describe a tape state change during the 'triggerTapeStateChangeValidScenarios' test
 */
struct TriggerTapeStateChangeBehaviour {
  cta::common::dataStructures::Tape::State fromState;
  cta::common::dataStructures::Tape::State toState;
  cta::common::dataStructures::Tape::State observedState;
  bool changeRaisedException;
  bool cleanupFlagActivated;
};

/**
 * This structure is used to parameterize scheduler tests.
 */
struct SchedulerTestParam {
  cta::SchedulerDatabaseFactory& m_dbFactory;
  std::optional<TriggerTapeStateChangeBehaviour> m_triggerTapeStateChangeBehaviour;

  SchedulerTestParam(cta::SchedulerDatabaseFactory& dbFactory) : m_dbFactory(dbFactory) {}

  SchedulerTestParam(cta::SchedulerDatabaseFactory& dbFactory,
                     TriggerTapeStateChangeBehaviour triggerTapeStateChangeBehaviour)
      : m_dbFactory(dbFactory),
        m_triggerTapeStateChangeBehaviour(triggerTapeStateChangeBehaviour) {}
};  // struct SchedulerTestParam

std::ostream& operator<<(std::ostream& os, const SchedulerTestParam& c) {
  if (!c.m_triggerTapeStateChangeBehaviour.has_value()) {
    return os << "Test";
  } else {
    auto& params = c.m_triggerTapeStateChangeBehaviour.value();
    return os << "{ "
              << "\"from\": " << "\"" << cta::common::dataStructures::Tape::stateToString(params.fromState) << "\""
              << ", "
              << "\"to\": " << "\"" << cta::common::dataStructures::Tape::stateToString(params.toState) << "\"" << ", "
              << "\"expected_state\": " << "\""
              << cta::common::dataStructures::Tape::stateToString(params.observedState) << "\"" << ", "
              << "\"expected_exception\": " << "\"" << (params.changeRaisedException ? "yes" : "no") << "\"" << ", "
              << "\"expected_cleanup\": " << "\"" << (params.cleanupFlagActivated ? "yes" : "no") << "\"" << " }";
  }
}

// Launches `count` threads that all spin-wait on a plain atomic barrier before calling `fn(i)`, so
// their calls land close enough together to reliably share a batching window, then joins all of
// them before returning. Deliberately not condition-variable-based: a mutex+condvar version of this
// barrier was tried first and had an intermittent lost-wakeup bug (the main thread's wait for
// readyCount==count relied on a notify that nothing reliably sent, so it depended on an OS spurious
// wakeup to ever proceed) — a busy-poll on an atomic can't lose a wakeup, so there is nothing here
// for that class of bug to hide in. Matches the equivalent helper in OpportunisticQueueBatcherTest.cpp.
void runConcurrently(int count, const std::function<void(int)>& fn) {
  std::atomic<int> readyCount {0};
  std::atomic<bool> go {false};

  std::vector<std::thread> threads;
  threads.reserve(count);
  for (int i = 0; i < count; ++i) {
    threads.emplace_back([&, i] {
      ++readyCount;
      while (!go.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      fn(i);
    });
  }

  while (readyCount.load(std::memory_order_acquire) < count) {
    std::this_thread::yield();
  }
  go.store(true, std::memory_order_release);

  for (auto& t : threads) {
    t.join();
  }
}

}  // namespace

/**
 * The scheduler test is a parameterized test.  It takes a pair of name server
 * and scheduler database factories as a parameter.
 */
class SchedulerTest : public ::testing::TestWithParam<SchedulerTestParam> {
public:
  SchedulerTest() : m_dummyLog("dummy", "dummy") {}

  class FailedToGetCatalogue : public std::exception {
  public:
    const char* what() const noexcept { return "Failed to get catalogue"; }
  };

  class FailedToGetScheduler : public std::exception {
  public:
    const char* what() const noexcept { return "Failed to get scheduler"; }
  };

  class FailedToGetSchedulerDB : public std::exception {
  public:
    const char* what() const noexcept { return "Failed to get scheduler db."; }
  };

  virtual void SetUp() {
    using namespace cta;

    // We do a deep reference to the member as the C++ compiler requires the function to be already defined if called implicitly
    const auto& factory = GetParam().m_dbFactory;
    // 1 connection was enough while every test in this fixture drove the catalogue from a single
    // thread. The opportunisticBatching* tests below fire several concurrent callers at once (see
    // their own comments for why that's fine for production connection pool sizing, unlike here),
    // so a single connection serializes them down to one at a time — matching production's own
    // default (cta.catalogue.numberofconnections 10) gives them room to actually run concurrently.
    const uint64_t nbConns = 10;
    const uint64_t nbArchiveFileListingConns = 10;
    //m_catalogue = std::make_unique<catalogue::SchemaCreatingSqliteCatalogue>(m_tempSqliteFile.path(), nbConns);
    m_catalogue = std::make_unique<catalogue::InMemoryCatalogue>(m_dummyLog, nbConns, nbArchiveFileListingConns);
    // Get the SchedulerDatabase from the factory
    auto sdb = factory.create(m_catalogue);
    // We don't check the specific type of the SchedulerDatabase as we intend to ge generic
    m_db = std::move(sdb);
    m_scheduler = std::make_unique<Scheduler>(*m_catalogue,
                                              *m_db,
                                              "schedulerBackendName",
                                              s_minFilesToWarrantAMount,
                                              s_minBytesToWarrantAMount);
  }

  virtual void TearDown() {
    m_scheduler.reset();
    m_catalogue.reset();
    m_db.reset();
  }

  cta::catalogue::Catalogue& getCatalogue() {
    cta::catalogue::Catalogue* const ptr = m_catalogue.get();
    if (nullptr == ptr) {
      throw FailedToGetCatalogue();
    }
    return *ptr;
  }

  cta::Scheduler& getScheduler() {
    cta::Scheduler* const ptr = m_scheduler.get();
    if (nullptr == ptr) {
      throw FailedToGetScheduler();
    }
    return *ptr;
  }

  cta::SchedulerDatabase& getSchedulerDB() {
    cta::SchedulerDatabase* const ptr = m_db.get();
    if (nullptr == ptr) {
      throw FailedToGetSchedulerDB();
    }
    return *ptr;
  }

  void setupDefaultCatalogue() {
    using namespace cta;
    auto& catalogue = getCatalogue();

    const std::string mountPolicyName = s_mountPolicyName;
    const uint64_t archivePriority = s_archivePriority;
    const uint64_t minArchiveRequestAge = s_minArchiveRequestAge;
    const uint64_t retrievePriority = s_retrievePriority;
    const uint64_t minRetrieveRequestAge = s_minRetrieveRequestAge;
    const std::string mountPolicyComment = "create mount group";

    catalogue::CreateMountPolicyAttributes mountPolicy;
    mountPolicy.name = mountPolicyName;
    mountPolicy.archivePriority = archivePriority;
    mountPolicy.minArchiveRequestAge = minArchiveRequestAge;
    mountPolicy.retrievePriority = retrievePriority;
    mountPolicy.minRetrieveRequestAge = minRetrieveRequestAge;
    mountPolicy.comment = mountPolicyComment;

    ASSERT_TRUE(catalogue.MountPolicy()->getMountPolicies().empty());

    catalogue.MountPolicy()->createMountPolicy(s_adminOnAdminHost, mountPolicy);

    const auto groups = catalogue.MountPolicy()->getMountPolicies();
    ASSERT_EQ(1, groups.size());
    auto& group = groups.front();
    ASSERT_EQ(mountPolicyName, group.name);
    ASSERT_EQ(archivePriority, group.archivePriority);
    ASSERT_EQ(minArchiveRequestAge, group.archiveMinRequestAge);
    ASSERT_EQ(retrievePriority, group.retrievePriority);
    ASSERT_EQ(minRetrieveRequestAge, group.retrieveMinRequestAge);
    ASSERT_EQ(mountPolicyComment, group.comment);

    m_catalogue->DiskInstance()->createDiskInstance(s_adminOnAdminHost, s_diskInstance, "comment");

    const std::string ruleComment = "create requester mount-rule";
    catalogue.RequesterMountRule()->createRequesterMountRule(s_adminOnAdminHost,
                                                             mountPolicyName,
                                                             s_diskInstance,
                                                             s_userName,
                                                             ruleComment);

    const auto rules = catalogue.RequesterMountRule()->getRequesterMountRules();
    ASSERT_EQ(1, rules.size());

    const common::dataStructures::RequesterMountRule rule = rules.front();

    ASSERT_EQ(s_userName, rule.name);
    ASSERT_EQ(mountPolicyName, rule.mountPolicy);
    ASSERT_EQ(ruleComment, rule.comment);
    ASSERT_EQ(s_adminOnAdminHost.username, rule.creationLog.username);
    ASSERT_EQ(s_adminOnAdminHost.host, rule.creationLog.host);
    ASSERT_EQ(rule.creationLog, rule.lastModificationLog);

    cta::common::dataStructures::VirtualOrganization vo;
    vo.name = s_vo;
    vo.comment = "comment";
    vo.writeMaxDrives = 1;
    vo.readMaxDrives = 1;
    vo.maxFileSize = 0;
    vo.diskInstanceName = s_diskInstance;
    vo.isRepackVo = false;
    m_catalogue->VO()->createVirtualOrganization(s_adminOnAdminHost, vo);

    common::dataStructures::StorageClass storageClass;
    storageClass.name = s_storageClassName;
    storageClass.nbCopies = 1;
    storageClass.vo.name = vo.name;
    storageClass.comment = "create storage class";
    m_catalogue->StorageClass()->createStorageClass(s_adminOnAdminHost, storageClass);

    const uint16_t nbPartialTapes = 1;
    const std::string tapePoolComment = "Tape-pool comment";
    // const bool tapePoolEncryption = false;
    const std::optional<std::string>& tapePoolEncryptionOpt = std::nullopt;
    const std::vector<std::string> tapePoolSupply;
    catalogue.TapePool()->createTapePool(s_adminOnAdminHost,
                                         s_tapePoolName,
                                         vo.name,
                                         nbPartialTapes,
                                         tapePoolEncryptionOpt,
                                         tapePoolSupply,
                                         tapePoolComment);
    const uint32_t copyNb = 1;
    const std::string archiveRouteComment = "Archive-route comment";
    catalogue.ArchiveRoute()->createArchiveRoute(s_adminOnAdminHost,
                                                 s_storageClassName,
                                                 copyNb,
                                                 cta::common::dataStructures::ArchiveRouteType::DEFAULT,
                                                 s_tapePoolName,
                                                 archiveRouteComment);

    cta::catalogue::MediaType mediaType;
    mediaType.name = s_mediaType;
    mediaType.capacityInBytes = s_mediaTypeCapacityInBytes;
    mediaType.cartridge = "cartridge";
    mediaType.comment = "comment";
    catalogue.MediaType()->createMediaType(s_adminOnAdminHost, mediaType);

    const std::string driveName = "tape_drive";
    const auto tapeDrive = getDefaultTapeDrive(driveName);
    catalogue.DriveState()->createTapeDrive(tapeDrive);
    const std::string driveName2 = "drive0";
    const auto tapeDrive2 = getDefaultTapeDrive(driveName2);
    catalogue.DriveState()->createTapeDrive(tapeDrive2);
  }

  cta::catalogue::CreateTapeAttributes getDefaultTape() {
    using namespace cta;

    catalogue::CreateTapeAttributes tape;
    tape.vid = s_vid;
    tape.mediaType = s_mediaType;
    tape.vendor = s_vendor;
    tape.logicalLibraryName = s_libraryName;
    tape.tapePoolName = s_tapePoolName;
    tape.full = false;
    tape.state = common::dataStructures::Tape::ACTIVE;
    tape.comment = "Comment";

    return tape;
  }

  cta::common::dataStructures::TapeDrive getDefaultTapeDrive(const std::string& driveName) {
    cta::common::dataStructures::TapeDrive tapeDrive;
    tapeDrive.driveName = driveName;
    tapeDrive.host = "admin_host";
    tapeDrive.logicalLibrary = "VLSTK10";
    tapeDrive.mountType = cta::common::dataStructures::MountType::NoMount;
    tapeDrive.driveStatus = cta::common::dataStructures::DriveStatus::Up;
    tapeDrive.desiredUp = false;
    tapeDrive.desiredForceDown = false;
    tapeDrive.diskSystemName = "dummyDiskSystemName";
    tapeDrive.reservedBytes = 694498291384;
    tapeDrive.reservationSessionId = 0;
    return tapeDrive;
  }

private:
  // Prevent copying
  SchedulerTest(const SchedulerTest&) = delete;

  // Prevent assignment
  SchedulerTest& operator=(const SchedulerTest&) = delete;

  cta::log::DummyLogger m_dummyLog;
  std::unique_ptr<cta::SchedulerDatabase> m_db;
  std::unique_ptr<cta::catalogue::Catalogue> m_catalogue;
  std::unique_ptr<cta::Scheduler> m_scheduler;

protected:
  // Default parameters for storage classes, etc...
  const std::string s_userName = "user_name";
  const std::string s_diskInstance = "disk_instance";
  const std::string s_storageClassName = "TestStorageClass";
  const cta::common::dataStructures::SecurityIdentity s_adminOnAdminHost = {"admin1", "host1"};
  const std::string s_tapePoolName = "TapePool";
  const std::string s_libraryName = "TestLogicalLibrary";
  const std::string s_vid = "TESTVID";
  const std::string s_mediaType = "TestMediaType";
  const std::string s_vendor = "TestVendor";
  const std::string s_mountPolicyName = "mount_group";
  const std::string s_repackMountPolicyName = "repack_mount_group";
  const bool s_defaultRepackNoRecall = false;
  const uint64_t s_minFilesToWarrantAMount = 5;
  const uint64_t s_minBytesToWarrantAMount = 2 * 1000 * 1000;
  const uint64_t s_archivePriority = 1;
  const uint64_t s_minArchiveRequestAge = 2;
  const uint64_t s_retrievePriority = 3;
  const uint64_t s_minRetrieveRequestAge = 4;
  const uint64_t s_mediaTypeCapacityInBytes = 10;
  const std::string s_vo = "vo";
  //TempFile m_tempSqliteFile;

};  // class SchedulerTest

/**
 * The trigger tape state change is a parameterized test.  In addition to the default parameters,
 * it should take a 'TriggerTapeStateChangeBehaviour' reference.
 */
class SchedulerTestTriggerTapeStateChangeBehaviour : public SchedulerTest {};

TEST_P(SchedulerTest, archive_to_new_file) {
  using namespace cta;

  setupDefaultCatalogue();
  Scheduler& scheduler = getScheduler();

  cta::common::dataStructures::EntryLog creationLog;
  creationLog.host = "host2";
  creationLog.time = 0;
  creationLog.username = "admin1";
  cta::common::dataStructures::DiskFileInfo diskFileInfo;
  diskFileInfo.gid = GROUP_2;
  diskFileInfo.owner_uid = CMS_USER;
  diskFileInfo.path = "path/to/file";
  cta::common::dataStructures::ArchiveRequest request;
  request.checksumBlob.insert(cta::checksum::ADLER32, "1111");
  request.creationLog = creationLog;
  request.diskFileInfo = diskFileInfo;
  request.diskFileID = "diskFileID";
  request.fileSize = 100 * 1000 * 1000;
  cta::common::dataStructures::RequesterIdentity requester;
  requester.name = s_userName;
  requester.group = "userGroup";
  request.requester = requester;
  request.srcURL = "srcURL";
  request.storageClass = s_storageClassName;
  // archive report url should have a value otherwise exception
  request.archiveReportURL = "test://archive-report-url";
  request.archiveErrorReportURL = "test://error-report-url";

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);
  const uint64_t archiveFileId =
    scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
  scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  scheduler.waitSchedulerDbSubthreadsComplete();

  {
    auto rqsts = scheduler.getPendingArchiveJobs(lc);
    ASSERT_EQ(1, rqsts.size());
    auto poolItor = rqsts.cbegin();
    ASSERT_FALSE(poolItor == rqsts.cend());
    const std::string pool = poolItor->first;
    ASSERT_TRUE(s_tapePoolName == pool);
    auto poolRqsts = poolItor->second;
    ASSERT_EQ(1, poolRqsts.size());
    std::set<std::string> remoteFiles;
    std::set<std::string> archiveFiles;
    for (auto rqstItor = poolRqsts.cbegin(); rqstItor != poolRqsts.cend(); rqstItor++) {
      remoteFiles.insert(rqstItor->request.diskFileInfo.path);
    }
    ASSERT_EQ(1, remoteFiles.size());
    ASSERT_FALSE(remoteFiles.find(request.diskFileInfo.path) == remoteFiles.end());
  }
}

#ifdef CTA_PGSCHED
// Opportunistic batching only exists for the postgres scheduler; the fixture's own getScheduler()
// is built with it disabled (see SetUp() above), so these tests build a second Scheduler instance,
// sharing the same catalogue/db, with batching enabled and a window wide enough that concurrent
// callers reliably land in the same batch.
TEST_P(SchedulerTest, opportunisticBatchingQueuesConcurrentArchiveRequests) {
  using namespace cta;

  setupDefaultCatalogue();
  auto& catalogue = getCatalogue();
  auto& db = getSchedulerDB();

  Scheduler batchingScheduler(catalogue, db, "schedulerBackendName");
  FrontendBatchingLayer batchingLayer(batchingScheduler,
                                      /*enableOpportunisticBatching=*/true,
                                      /*opportunisticBatchingWindowMs=*/200,
                                      /*opportunisticBatchingMaxBatchSize=*/1000);

  // A StringLogger (rather than DummyLogger) lets us confirm below that requests were genuinely
  // batched together (batchSize > 1 in at least one resolveArchiveBatch() round), not merely routed
  // through the batcher one at a time -- resolveArchiveBatch() logs "batchSize" on every round.
  log::StringLogger dl("dummy", "opportunisticBatchingQueuesConcurrentArchiveRequests", log::INFO);
  constexpr int nbRequests = 10;
  std::vector<std::string> results(nbRequests);
  std::vector<std::exception_ptr> errors(nbRequests);

  runConcurrently(nbRequests, [&](int i) {
    log::LogContext lc(dl);
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file" + std::to_string(i);
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, "1111");
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID" + std::to_string(i);
    request.fileSize = 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "test://archive-report-url";
    request.archiveErrorReportURL = "test://error-report-url";

    try {
      const uint64_t archiveFileId =
        batchingScheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
      results[i] = batchingLayer.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
    } catch (...) {
      errors[i] = std::current_exception();
    }
  });

  for (int i = 0; i < nbRequests; ++i) {
    ASSERT_FALSE(errors[i]) << "request " << i << " failed unexpectedly";
    ASSERT_FALSE(results[i].empty()) << "request " << i << " returned no request id";
  }

  // Confirm requests were actually batched together, not just individually routed through the
  // batcher: at least one resolveArchiveBatch() round must have processed more than one item.
  const std::string capturedLog = dl.getLog();
  std::smatch match;
  auto searchStart = capturedLog.cbegin();
  std::vector<size_t> batchSizesSeen;
  while (std::regex_search(searchStart, capturedLog.cend(), match, std::regex(R"re(batchSize="(\d+)")re"))) {
    batchSizesSeen.push_back(static_cast<size_t>(std::stoul(match[1])));
    searchStart = match.suffix().first;
  }
  const size_t maxBatchSizeSeen =
    batchSizesSeen.empty() ? 0 : *std::max_element(batchSizesSeen.begin(), batchSizesSeen.end());
  ASSERT_GT(maxBatchSizeSeen, 1u) << "no resolveArchiveBatch() round batched more than one request together, log:\n"
                                  << capturedLog;

  batchingScheduler.waitSchedulerDbSubthreadsComplete();

  log::LogContext lc(dl);
  auto rqsts = batchingScheduler.getPendingArchiveJobs(lc);
  ASSERT_EQ(1, rqsts.size());
  auto& poolRqsts = rqsts.cbegin()->second;
  ASSERT_EQ(static_cast<size_t>(nbRequests), poolRqsts.size());
  std::set<std::string> diskFilePaths;
  for (auto& r : poolRqsts) {
    diskFilePaths.insert(r.request.diskFileInfo.path);
  }
  ASSERT_EQ(static_cast<size_t>(nbRequests), diskFilePaths.size());
}

TEST_P(SchedulerTest, opportunisticBatchingIsolatesAPerItemArchiveFailure) {
  using namespace cta;

  setupDefaultCatalogue();
  auto& catalogue = getCatalogue();
  auto& db = getSchedulerDB();

  Scheduler batchingScheduler(catalogue, db, "schedulerBackendName");
  FrontendBatchingLayer batchingLayer(batchingScheduler,
                                      /*enableOpportunisticBatching=*/true,
                                      /*opportunisticBatchingWindowMs=*/200,
                                      /*opportunisticBatchingMaxBatchSize=*/1000);

  log::DummyLogger dl("", "");
  constexpr int nbRequests = 5;
  constexpr int badRequestIndex = 2;
  std::vector<std::string> results(nbRequests);
  std::vector<std::exception_ptr> errors(nbRequests);

  runConcurrently(nbRequests, [&](int i) {
    log::LogContext lc(dl);
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file" + std::to_string(i);
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, "1111");
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID" + std::to_string(i);
    request.fileSize = 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.archiveReportURL = "test://archive-report-url";
    request.archiveErrorReportURL = "test://error-report-url";

    try {
      if (i == badRequestIndex) {
        // Deliberately bypass checkAndGetNextArchiveFileId(), which already validates the storage
        // class itself (RdbmsArchiveFileCatalogue::checkAndGetNextArchiveFileId()) — that would fail
        // this request before it ever reached the batcher, testing nothing about stage 1 isolation
        // inside resolveArchiveBatch()'s own getArchiveFileQueueCriteria() call. An arbitrary,
        // unused-elsewhere id is enough to exercise that stage 1 check specifically.
        request.storageClass = "NoSuchStorageClass";
        results[i] = batchingLayer.queueArchiveWithGivenId(1000000 + i, s_diskInstance, request, lc);
      } else {
        request.storageClass = s_storageClassName;
        const uint64_t archiveFileId =
          batchingScheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
        results[i] = batchingLayer.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
      }
    } catch (...) {
      errors[i] = std::current_exception();
    }
  });

  for (int i = 0; i < nbRequests; ++i) {
    if (i == badRequestIndex) {
      ASSERT_TRUE(errors[i]) << "the bad request should have failed";
    } else {
      ASSERT_FALSE(errors[i]) << "request " << i << " should not have been affected by the bad one";
      ASSERT_FALSE(results[i].empty());
    }
  }
}
#endif

TEST_P(SchedulerTest, archive_report_and_retrieve_new_file) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  uint64_t archiveFileId;
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Check that we have the file in the queues
  // TODO: for this to work all the time, we need an index of all requests
  // (otherwise we miss the selected ones).
  // Could also be limited to querying by ID (global index needed)
  bool found = false;
  for (auto& tp : scheduler.getPendingArchiveJobs(lc)) {
    for (auto& req : tp.second) {
      if (req.archiveFileID == archiveFileId) {
        found = true;
      }
    }
  }
  ASSERT_TRUE(found);

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = true;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }

  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    //Test that no mount is available when a logical library is disabled
    ASSERT_EQ(nullptr, mount.get());
    catalogue.LogicalLibrary()->setLogicalLibraryDisabled(s_adminOnAdminHost, s_libraryName, false);
    //continue our test
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    const auto archiveDriveState = catalogue.DriveState()->getTapeDrive(driveName);
    ASSERT_TRUE(archiveDriveState.has_value());
    ASSERT_EQ(s_archivePriority, archiveDriveState->currentPriority.value());
    auto& osdb = getSchedulerDB();
    auto mi = osdb.getMountInfo(lc);
    SchedulerDatabase::TapeMountDecisionInfo& tmdi = *mi;
    scheduler.fillMountPolicyNamesForPotentialMounts(tmdi, lc);
    scheduler.getExistingAndNextMounts(tmdi, lc);
    ASSERT_EQ(1, mi->existingOrNextMounts.size());
    ASSERT_EQ("TapePool", mi->existingOrNextMounts.front().tapePool);
    ASSERT_EQ("TESTVID", mi->existingOrNextMounts.front().vid);
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);  // maybe bytesRequested (the second number) is too low?
    ASSERT_NE(nullptr, archiveJobBatch.front().get());          // now it's here
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 1;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveJobBatch = archiveMount->getNextJobBatch(1, 1, lc);
    ASSERT_EQ(0, archiveJobBatch.size());
    archiveMount->complete();
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
  }

  {
    // Emulate the reporter process reporting successful transfer to tape to the disk system
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_NE(0, jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
    ASSERT_EQ(0, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  }

  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    scheduler.queueRetrieve("disk_instance", request, lc);
    scheduler.waitSchedulerDbSubthreadsComplete();
  }

  // Check that the retrieve request is queued
  {
    auto rqsts = scheduler.getPendingRetrieveJobs(lc);
    // We expect 1 tape with queued jobs
    ASSERT_EQ(1, rqsts.size());
    // We expect the queue to contain 1 job
    ASSERT_EQ(1, rqsts.cbegin()->second.size());
    // We expect the job to be single copy
    auto& job = rqsts.cbegin()->second.back();
    ASSERT_EQ(1, job.tapeCopies.size());
    // We expect the copy to be on the provided tape.
    ASSERT_TRUE(s_vid == job.tapeCopies.cbegin()->first);
    // Check the remote target
    ASSERT_EQ("dstURL", job.request.dstURL);
    // Check the archive file ID
    ASSERT_EQ(archiveFileId, job.request.archiveFileID);

    // Check that we can retrieve jobs by VID

    // Get the vid from the above job and submit a separate request for the same vid
    auto vid = rqsts.begin()->second.back().tapeCopies.begin()->first;
    auto rqsts_vid = scheduler.getPendingRetrieveJobs(vid, lc);
    // same tests as above
    ASSERT_EQ(1, rqsts_vid.size());
    auto& job_vid = rqsts_vid.back();
    ASSERT_EQ(1, job_vid.tapeCopies.size());
    ASSERT_TRUE(s_vid == job_vid.tapeCopies.cbegin()->first);
    ASSERT_EQ("dstURL", job_vid.request.dstURL);
    ASSERT_EQ(archiveFileId, job_vid.request.archiveFileID);
  }

  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount.get()->getMountType());
    std::unique_ptr<cta::RetrieveMount> retrieveMount;
    retrieveMount.reset(dynamic_cast<cta::RetrieveMount*>(mount.release()));
    ASSERT_NE(nullptr, retrieveMount.get());
    retrieveMount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    const auto retrieveDriveState = catalogue.DriveState()->getTapeDrive(driveName);
    ASSERT_TRUE(retrieveDriveState.has_value());
    ASSERT_EQ(s_retrievePriority, retrieveDriveState->currentPriority.value());
    std::unique_ptr<cta::RetrieveJob> retrieveJob;
    auto jobBatch = retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(1, jobBatch.size());
    retrieveJob.reset(jobBatch.front().release());
    ASSERT_NE(nullptr, retrieveJob.get());
    retrieveJob->asyncSetSuccessful();
    std::queue<std::unique_ptr<cta::RetrieveJob>> jobQueue;
    jobQueue.push(std::move(retrieveJob));
    retrieveMount->setJobBatchTransferred(jobQueue, lc);
    jobBatch = retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, jobBatch.size());
    const cta::common::dataStructures::DriveInfo readyDrive {driveName,
                                                             retrieveDriveState->host,
                                                             retrieveDriveState->logicalLibrary,
                                                             "",
                                                             ""};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      readyDrive,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    const auto freeDriveState = catalogue.DriveState()->getTapeDrive(driveName);
    ASSERT_TRUE(freeDriveState.has_value());
    ASSERT_EQ(0, freeDriveState->currentPriority.value());
  }
}

#ifdef CTA_PGSCHED
// See the opportunisticBatching* archive tests above for why this builds a second Scheduler with
// batching enabled rather than using the fixture's own getScheduler(). Getting files onto tape in
// the first place is done with the fixture's own (batching-disabled) scheduler, exactly as in
// archive_report_and_retrieve_new_file above, just for a handful of files instead of one; only the
// concurrent queueRetrieve() calls at the end go through the batching scheduler.
TEST_P(SchedulerTest, opportunisticBatchingQueuesConcurrentRetrieveRequests) {
  using namespace cta;

  setupDefaultCatalogue();
  auto& catalogue = getCatalogue();
  Scheduler& scheduler = getScheduler();
  auto& db = getSchedulerDB();

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);

  // Must be >= s_minFilesToWarrantAMount (see SetUp() above): getNextMount() otherwise falls back
  // to an age-based criterion truncated to whole seconds, which can flake depending on whether the
  // archive-then-mount sequence happens to straddle a wall-clock second boundary.
  constexpr int nbFiles = 5;

  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }
  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  std::vector<uint64_t> archiveFileIds(nbFiles);
  for (int i = 0; i < nbFiles; ++i) {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file" + std::to_string(i);
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID" + std::to_string(i);
    request.fileSize = 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileIds[i] =
      scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileIds[i], s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Emulate a tape server: mount, write all nbFiles to tape, report success — same sequence as
  // archive_report_and_retrieve_new_file above, generalized to a batch of jobs instead of one.
  {
    std::unique_ptr<cta::TapeMount> mount;
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);

    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(nbFiles, 100 * 1000 * 1000, lc);
    ASSERT_EQ(static_cast<size_t>(nbFiles), archiveJobBatch.size());

    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    uint64_t fSeq = 1;
    for (auto& archiveJob : archiveJobBatch) {
      archiveJob->tapeFile.blockId = fSeq;
      archiveJob->tapeFile.fSeq = fSeq;
      archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
      archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
      archiveJob->tapeFile.copyNb = 1;
      archiveJob->validate();
      sDBarchiveJobBatch.emplace(std::move(archiveJob));
      ++fSeq;
    }
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    ASSERT_EQ(0u, failedToReportArchiveJobs.size());
    archiveMount->complete();
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
  }

  {
    // Emulate the reporter process reporting successful transfer to tape to the disk system.
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(nbFiles, lc);
    ASSERT_EQ(static_cast<size_t>(nbFiles), jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
  }

  // All nbFiles are now on tape. Fire nbFiles concurrent retrieve requests, one per file, through a
  // FrontendBatchingLayer with opportunistic batching enabled.
  Scheduler batchingScheduler(catalogue, db, "schedulerBackendName");
  FrontendBatchingLayer batchingLayer(batchingScheduler,
                                      /*enableOpportunisticBatching=*/true,
                                      /*opportunisticBatchingWindowMs=*/200,
                                      /*opportunisticBatchingMaxBatchSize=*/1000);

  std::vector<std::string> results(nbFiles);
  std::vector<std::exception_ptr> errors(nbFiles);

  runConcurrently(nbFiles, [&](int i) {
    log::LogContext threadLc(dl);
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file" + std::to_string(i);
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileIds[i];
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL" + std::to_string(i);
    request.requester.name = s_userName;
    request.requester.group = "userGroup";

    try {
      results[i] = batchingLayer.queueRetrieve(s_diskInstance, request, threadLc);
    } catch (...) {
      errors[i] = std::current_exception();
    }
  });

  for (int i = 0; i < nbFiles; ++i) {
    ASSERT_FALSE(errors[i]) << "retrieve " << i << " failed unexpectedly";
    ASSERT_FALSE(results[i].empty()) << "retrieve " << i << " returned no request id";
  }

  batchingScheduler.waitSchedulerDbSubthreadsComplete();

  auto rqsts = batchingScheduler.getPendingRetrieveJobs(lc);
  size_t totalJobs = 0;
  for (auto& [vid, jobs] : rqsts) {
    totalJobs += jobs.size();
  }
  ASSERT_EQ(static_cast<size_t>(nbFiles), totalJobs);
}

TEST_P(SchedulerTest, opportunisticBatchingIsolatesAPerItemRetrieveFailure) {
  using namespace cta;

  setupDefaultCatalogue();
  auto& catalogue = getCatalogue();
  Scheduler& scheduler = getScheduler();
  auto& db = getSchedulerDB();

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);

  constexpr int nbFiles = 5;
  constexpr int badRequestIndex = 2;

  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }
  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  std::vector<uint64_t> archiveFileIds(nbFiles);
  for (int i = 0; i < nbFiles; ++i) {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file" + std::to_string(i);
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID" + std::to_string(i);
    request.fileSize = 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileIds[i] =
      scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileIds[i], s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Emulate a tape server: mount, write all nbFiles to tape, report success — same sequence as
  // opportunisticBatchingQueuesConcurrentRetrieveRequests above.
  {
    std::unique_ptr<cta::TapeMount> mount;
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);

    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(nbFiles, 100 * 1000 * 1000, lc);
    ASSERT_EQ(static_cast<size_t>(nbFiles), archiveJobBatch.size());

    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    uint64_t fSeq = 1;
    for (auto& archiveJob : archiveJobBatch) {
      archiveJob->tapeFile.blockId = fSeq;
      archiveJob->tapeFile.fSeq = fSeq;
      archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
      archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
      archiveJob->tapeFile.copyNb = 1;
      archiveJob->validate();
      sDBarchiveJobBatch.emplace(std::move(archiveJob));
      ++fSeq;
    }
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    ASSERT_EQ(0u, failedToReportArchiveJobs.size());
    archiveMount->complete();
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
  }

  {
    // Emulate the reporter process reporting successful transfer to tape to the disk system.
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(nbFiles, lc);
    ASSERT_EQ(static_cast<size_t>(nbFiles), jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
  }

  // All nbFiles are now on tape. Fire nbFiles concurrent retrieve requests, one per file, through a
  // FrontendBatchingLayer with opportunistic batching enabled. badRequestIndex uses an archive file ID
  // that was never archived, exercising resolveRetrieveBatch()'s stage 1 isolation (same pattern as
  // opportunisticBatchingIsolatesAPerItemArchiveFailure): that one request must fail on its own
  // without affecting the others sharing its batch.
  Scheduler batchingScheduler(catalogue, db, "schedulerBackendName");
  FrontendBatchingLayer batchingLayer(batchingScheduler,
                                      /*enableOpportunisticBatching=*/true,
                                      /*opportunisticBatchingWindowMs=*/200,
                                      /*opportunisticBatchingMaxBatchSize=*/1000);

  // A StringLogger lets us confirm below that the bad request shared a genuine multi-item batch with
  // the good ones, rather than isolation only ever being exercised one request at a time.
  log::StringLogger batchingLog("dummy", "opportunisticBatchingIsolatesAPerItemRetrieveFailure", log::INFO);
  std::vector<std::string> results(nbFiles);
  std::vector<std::exception_ptr> errors(nbFiles);

  runConcurrently(nbFiles, [&](int i) {
    log::LogContext threadLc(batchingLog);
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file" + std::to_string(i);
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = (i == badRequestIndex) ? 999999999UL : archiveFileIds[i];
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL" + std::to_string(i);
    request.requester.name = s_userName;
    request.requester.group = "userGroup";

    try {
      results[i] = batchingLayer.queueRetrieve(s_diskInstance, request, threadLc);
    } catch (...) {
      errors[i] = std::current_exception();
    }
  });

  for (int i = 0; i < nbFiles; ++i) {
    if (i == badRequestIndex) {
      ASSERT_TRUE(errors[i]) << "the bad request should have failed";
    } else {
      ASSERT_FALSE(errors[i]) << "retrieve " << i << " should not have been affected by the bad one";
      ASSERT_FALSE(results[i].empty()) << "retrieve " << i << " returned no request id";
    }
  }

  const std::string capturedLog = batchingLog.getLog();
  std::smatch match;
  auto searchStart = capturedLog.cbegin();
  size_t maxBatchSizeSeen = 0;
  while (std::regex_search(searchStart, capturedLog.cend(), match, std::regex(R"re(batchSize="(\d+)")re"))) {
    maxBatchSizeSeen = std::max(maxBatchSizeSeen, static_cast<size_t>(std::stoul(match[1])));
    searchStart = match.suffix().first;
  }
  ASSERT_GT(maxBatchSizeSeen, 1u) << "no resolveRetrieveBatch() round batched more than one request together, "
                                     "so the bad request's isolation from the others was never actually tested "
                                     "within a shared batch, log:\n"
                                  << capturedLog;

  batchingScheduler.waitSchedulerDbSubthreadsComplete();

  auto rqsts = batchingScheduler.getPendingRetrieveJobs(lc);
  size_t totalJobs = 0;
  for (auto& [vid, jobs] : rqsts) {
    totalJobs += jobs.size();
  }
  ASSERT_EQ(static_cast<size_t>(nbFiles - 1), totalJobs);
}
#endif

TEST_P(SchedulerTest, archive_report_and_retrieve_new_file_with_specific_mount_policy) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();

#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  uint64_t archiveFileId;
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Check that we have the file in the queues
  // TODO: for this to work all the time, we need an index of all requests
  // (otherwise we miss the selected ones).
  // Could also be limited to querying by ID (global index needed)
  bool found = false;
  for (auto& tp : scheduler.getPendingArchiveJobs(lc)) {
    for (auto& req : tp.second) {
      if (req.archiveFileID == archiveFileId) {
        found = true;
      }
    }
  }
  ASSERT_TRUE(found);

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = true;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }

  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string driveName = "tape_drive";

  catalogue.Tape()->tapeLabelled(s_vid, "tape_drive");

  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    //Test that no mount is available when a logical library is disabled
    ASSERT_EQ(nullptr, mount.get());
    catalogue.LogicalLibrary()->setLogicalLibraryDisabled(s_adminOnAdminHost, s_libraryName, false);
    //continue our test
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    auto& osdb = getSchedulerDB();
    auto mi = osdb.getMountInfo(lc);
    SchedulerDatabase::TapeMountDecisionInfo& tmdi = *mi;
    scheduler.fillMountPolicyNamesForPotentialMounts(tmdi, lc);
    scheduler.getExistingAndNextMounts(tmdi, lc);
    ASSERT_EQ(1, mi->existingOrNextMounts.size());
    ASSERT_EQ("TapePool", mi->existingOrNextMounts.front().tapePool);
    ASSERT_EQ("TESTVID", mi->existingOrNextMounts.front().vid);
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    auto archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_NE(nullptr, archiveJobBatch.front().get());
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 1;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, archiveJobBatch.size());
    archiveMount->complete();
  }

  {
    // Emulate the the reporter process reporting successful transfer to tape to the disk system
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_NE(0, jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
    ASSERT_EQ(0, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  }

  {
    //create custom mount policy for retrieve
    catalogue::CreateMountPolicyAttributes mountPolicy;
    mountPolicy.name = "custom_mount_policy";
    mountPolicy.archivePriority = s_archivePriority;
    mountPolicy.minArchiveRequestAge = s_minArchiveRequestAge;
    mountPolicy.retrievePriority = s_retrievePriority;
    mountPolicy.minRetrieveRequestAge = s_minRetrieveRequestAge;
    mountPolicy.comment = "custom mount policy";

    catalogue.MountPolicy()->createMountPolicy(s_adminOnAdminHost, mountPolicy);
  }

  {
    //queue retrieve
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    request.mountPolicy = "custom_mount_policy";
    scheduler.queueRetrieve("disk_instance", request, lc);
    scheduler.waitSchedulerDbSubthreadsComplete();
  }

  // Check that the retrieve request is queued
  {
    auto rqsts = scheduler.getPendingRetrieveJobs(lc);
    // We expect 1 tape with queued jobs
    ASSERT_EQ(1, rqsts.size());
    // We expect the queue to contain 1 job
    ASSERT_EQ(1, rqsts.cbegin()->second.size());
    // We expect the job to be single copy
    auto& job = rqsts.cbegin()->second.back();
    ASSERT_EQ(1, job.tapeCopies.size());
    // We expect the copy to be on the provided tape.
    ASSERT_TRUE(s_vid == job.tapeCopies.cbegin()->first);
    // Check the remote target
    ASSERT_EQ("dstURL", job.request.dstURL);
    // Check the archive file ID
    ASSERT_EQ(archiveFileId, job.request.archiveFileID);

    // Check that we can retrieve jobs by VID

    // Get the vid from the above job and submit a separate request for the same vid
    auto vid = rqsts.begin()->second.back().tapeCopies.begin()->first;
    auto rqsts_vid = scheduler.getPendingRetrieveJobs(vid, lc);
    // same tests as above
    ASSERT_EQ(1, rqsts_vid.size());
    auto& job_vid = rqsts_vid.back();
    ASSERT_EQ(1, job_vid.tapeCopies.size());
    ASSERT_TRUE(s_vid == job_vid.tapeCopies.cbegin()->first);
    ASSERT_EQ("dstURL", job_vid.request.dstURL);
    ASSERT_EQ(archiveFileId, job_vid.request.archiveFileID);
  }

  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount.get()->getMountType());
    std::unique_ptr<cta::RetrieveMount> retrieveMount;
    retrieveMount.reset(dynamic_cast<cta::RetrieveMount*>(mount.release()));
    ASSERT_NE(nullptr, retrieveMount.get());
    std::unique_ptr<cta::RetrieveJob> retrieveJob;
    auto jobBatch = retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(1, jobBatch.size());
    retrieveJob.reset(jobBatch.front().release());
    ASSERT_NE(nullptr, retrieveJob.get());
    retrieveJob->asyncSetSuccessful();
    std::queue<std::unique_ptr<cta::RetrieveJob>> jobQueue;
    jobQueue.push(std::move(retrieveJob));
    retrieveMount->setJobBatchTransferred(jobQueue, lc);
    jobBatch = retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, jobBatch.size());
  }
}

TEST_P(SchedulerTest, archive_report_and_retrieve_new_dual_copy_file) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  // Setup catalogue for dual tape copies
  const std::string tapePool1Name = "tape_pool_1";
  const std::string tapePool2Name = "tape_pool_2";
  const std::string dualCopyStorageClassName = "dual_copy";
  {
    using namespace cta;

    const std::string mountPolicyName = s_mountPolicyName;
    const uint64_t archivePriority = s_archivePriority;
    const uint64_t minArchiveRequestAge = s_minArchiveRequestAge;
    const uint64_t retrievePriority = s_retrievePriority;
    const uint64_t minRetrieveRequestAge = s_minRetrieveRequestAge;
    const std::string mountPolicyComment = "create mount group";

    catalogue::CreateMountPolicyAttributes mountPolicy;
    mountPolicy.name = mountPolicyName;
    mountPolicy.archivePriority = archivePriority;
    mountPolicy.minArchiveRequestAge = minArchiveRequestAge;
    mountPolicy.retrievePriority = retrievePriority;
    mountPolicy.minRetrieveRequestAge = minRetrieveRequestAge;
    mountPolicy.comment = mountPolicyComment;

    ASSERT_TRUE(catalogue.MountPolicy()->getMountPolicies().empty());

    catalogue.MountPolicy()->createMountPolicy(s_adminOnAdminHost, mountPolicy);

    const auto groups = catalogue.MountPolicy()->getMountPolicies();
    ASSERT_EQ(1, groups.size());
    const common::dataStructures::MountPolicy group = groups.front();
    ASSERT_EQ(mountPolicyName, group.name);
    ASSERT_EQ(archivePriority, group.archivePriority);
    ASSERT_EQ(minArchiveRequestAge, group.archiveMinRequestAge);
    ASSERT_EQ(retrievePriority, group.retrievePriority);
    ASSERT_EQ(minRetrieveRequestAge, group.retrieveMinRequestAge);
    ASSERT_EQ(mountPolicyComment, group.comment);

    cta::common::dataStructures::DiskInstance di;
    di.name = s_diskInstance;
    di.comment = "comment";
    catalogue.DiskInstance()->createDiskInstance(s_adminOnAdminHost, di.name, di.comment);

    const std::string ruleComment = "create requester mount-rule";
    catalogue.RequesterMountRule()->createRequesterMountRule(s_adminOnAdminHost,
                                                             mountPolicyName,
                                                             di.name,
                                                             s_userName,
                                                             ruleComment);

    const auto rules = catalogue.RequesterMountRule()->getRequesterMountRules();
    ASSERT_EQ(1, rules.size());

    const common::dataStructures::RequesterMountRule rule = rules.front();

    ASSERT_EQ(s_userName, rule.name);
    ASSERT_EQ(mountPolicyName, rule.mountPolicy);
    ASSERT_EQ(ruleComment, rule.comment);
    ASSERT_EQ(s_adminOnAdminHost.username, rule.creationLog.username);
    ASSERT_EQ(s_adminOnAdminHost.host, rule.creationLog.host);
    ASSERT_EQ(rule.creationLog, rule.lastModificationLog);

    cta::common::dataStructures::VirtualOrganization vo;
    vo.name = s_vo;
    vo.comment = "comment";
    vo.writeMaxDrives = 1;
    vo.readMaxDrives = 1;
    vo.maxFileSize = 0;
    vo.diskInstanceName = s_diskInstance;
    vo.isRepackVo = false;
    catalogue.VO()->createVirtualOrganization(s_adminOnAdminHost, vo);

    common::dataStructures::StorageClass storageClass;
    storageClass.name = dualCopyStorageClassName;
    storageClass.nbCopies = 2;
    storageClass.vo.name = vo.name;
    storageClass.comment = "create dual copy storage class";
    catalogue.StorageClass()->createStorageClass(s_adminOnAdminHost, storageClass);

    const uint16_t nbPartialTapes = 1;
    const std::string tapePool1Comment = "Tape-pool for copy number 1";
    const std::string tapePool2Comment = "Tape-pool for copy number 2";
    // const bool tapePoolEncryption = false;
    const std::optional<std::string>& tapePoolEncryptionOpt = std::nullopt;
    const std::vector<std::string> tapePoolSupply;
    catalogue.TapePool()->createTapePool(s_adminOnAdminHost,
                                         tapePool1Name,
                                         vo.name,
                                         nbPartialTapes,
                                         tapePoolEncryptionOpt,
                                         tapePoolSupply,
                                         tapePool1Comment);
    catalogue.TapePool()->createTapePool(s_adminOnAdminHost,
                                         tapePool2Name,
                                         vo.name,
                                         nbPartialTapes,
                                         tapePoolEncryptionOpt,
                                         tapePoolSupply,
                                         tapePool2Comment);

    const std::string archiveRoute1Comment = "Archive-route for copy number 1";
    const std::string archiveRoute2Comment = "Archive-route for copy number 2";
    const uint32_t archiveRoute1CopyNb = 1;
    const uint32_t archiveRoute2CopyNb = 2;
    catalogue.ArchiveRoute()->createArchiveRoute(s_adminOnAdminHost,
                                                 dualCopyStorageClassName,
                                                 archiveRoute1CopyNb,
                                                 cta::common::dataStructures::ArchiveRouteType::DEFAULT,
                                                 tapePool1Name,
                                                 archiveRoute1Comment);
    catalogue.ArchiveRoute()->createArchiveRoute(s_adminOnAdminHost,
                                                 dualCopyStorageClassName,
                                                 archiveRoute2CopyNb,
                                                 cta::common::dataStructures::ArchiveRouteType::DEFAULT,
                                                 tapePool2Name,
                                                 archiveRoute1Comment);

    cta::catalogue::MediaType mediaType;
    mediaType.name = s_mediaType;
    mediaType.capacityInBytes = s_mediaTypeCapacityInBytes;
    mediaType.cartridge = "cartridge";
    mediaType.comment = "comment";
    catalogue.MediaType()->createMediaType(s_adminOnAdminHost, mediaType);

    const std::string driveName = "tape_drive";
    const auto tapeDrive = getDefaultTapeDrive(driveName);
    catalogue.DriveState()->createTapeDrive(tapeDrive);
    const std::string driveName2 = "drive0";
    const auto tapeDrive2 = getDefaultTapeDrive(driveName2);
    catalogue.DriveState()->createTapeDrive(tapeDrive2);
  }

#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  uint64_t archiveFileId;
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = dualCopyStorageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Check that we have the file in the queues
  // TODO: for this to work all the time, we need an index of all requests
  // (otherwise we miss the selected ones).
  // Could also be limited to querying by ID (global index needed)
  bool found = false;
  for (auto& tp : scheduler.getPendingArchiveJobs(lc)) {
    for (auto& req : tp.second) {
      if (req.archiveFileID == archiveFileId) {
        found = true;
      }
    }
  }
  ASSERT_TRUE(found);

  // Create the environment for the migration of copy 1 to happen (library +
  // tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = true;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }

  const std::string copy1TapeVid = "COPY_1_TAPE";
  {
    using namespace cta;

    catalogue::CreateTapeAttributes tape;
    tape.vid = copy1TapeVid;
    tape.mediaType = s_mediaType;
    tape.vendor = s_vendor;
    tape.logicalLibraryName = s_libraryName;
    tape.tapePoolName = tapePool1Name;
    tape.full = false;
    tape.state = common::dataStructures::Tape::ACTIVE;
    tape.comment = "Comment";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string driveName = "tape_drive";

  catalogue.Tape()->tapeLabelled(copy1TapeVid, driveName);

  // Archive copy 1 to tape
  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);

    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    //Test that no mount is available when a logical library is disabled
    ASSERT_EQ(nullptr, mount.get());
    catalogue.LogicalLibrary()->setLogicalLibraryDisabled(s_adminOnAdminHost, s_libraryName, false);
    //continue our test
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    auto& osdb = getSchedulerDB();
    auto mi = osdb.getMountInfo(lc);
    SchedulerDatabase::TapeMountDecisionInfo& tmdi = *mi;
    scheduler.fillMountPolicyNamesForPotentialMounts(tmdi, lc);
    scheduler.getExistingAndNextMounts(tmdi, lc);
    ASSERT_EQ(1, mi->existingOrNextMounts.size());
    ASSERT_EQ(tapePool1Name, mi->existingOrNextMounts.front().tapePool);
    ASSERT_EQ(copy1TapeVid, mi->existingOrNextMounts.front().vid);
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_NE(nullptr, archiveJobBatch.front().get());
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 1;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, archiveJobBatch.size());
    archiveMount->complete();
  }

  {
    // Check that there are no jobs to report because only 1 copy of a dual copy
    // file has been archived
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_EQ(0, jobsToReport.size());
  }

  // Create the environment for the migration of copy 2 to happen (library +
  // tape)
  catalogue.LogicalLibrary()->setLogicalLibraryDisabled(s_adminOnAdminHost, s_libraryName, true);
  const std::string copy2TapeVid = "COPY_2_TAPE";
  {
    using namespace cta;

    catalogue::CreateTapeAttributes tape;
    tape.vid = copy2TapeVid;
    tape.mediaType = s_mediaType;
    tape.vendor = s_vendor;
    tape.logicalLibraryName = s_libraryName;
    tape.tapePoolName = tapePool2Name;
    tape.full = false;
    tape.state = common::dataStructures::Tape::ACTIVE;
    tape.comment = "Comment";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  catalogue.Tape()->tapeLabelled(copy2TapeVid, driveName);

  // Archive copy 2 to tape
  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    //Test that no mount is available when a logical library is disabled
    ASSERT_EQ(nullptr, mount.get());
    catalogue.LogicalLibrary()->setLogicalLibraryDisabled(s_adminOnAdminHost, s_libraryName, false);
    //continue our test
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    auto& osdb = getSchedulerDB();
    auto mi = osdb.getMountInfo(lc);
    SchedulerDatabase::TapeMountDecisionInfo& tmdi = *mi;
    scheduler.fillMountPolicyNamesForPotentialMounts(tmdi, lc);
    scheduler.getExistingAndNextMounts(tmdi, lc);
    ASSERT_EQ(1, mi->existingOrNextMounts.size());
    ASSERT_EQ(tapePool2Name, mi->existingOrNextMounts.front().tapePool);
    ASSERT_EQ(copy2TapeVid, mi->existingOrNextMounts.front().vid);
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_NE(nullptr, archiveJobBatch.front().get());
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 2;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, archiveJobBatch.size());
    archiveMount->complete();
  }

  {
    // Emulate the reporter process reporting successful transfer to tape to the disk system
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_NE(0, jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
    ASSERT_EQ(0, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  }

  // Check that there are now two tape copies in the catalogue
  {
    common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    std::optional<std::string> activity;
    const common::dataStructures::RetrieveFileQueueCriteria queueCriteria =
      catalogue.TapeFile()->prepareToRetrieveFile(s_diskInstance, archiveFileId, requester, activity, lc);
    ASSERT_EQ(2, queueCriteria.archiveFile.tapeFiles.size());

    std::map<uint8_t, common::dataStructures::TapeFile> copyNbToTape;
    for (auto& tapeFile : queueCriteria.archiveFile.tapeFiles) {
      if (copyNbToTape.end() != copyNbToTape.find(tapeFile.copyNb)) {
        FAIL() << "Duplicate copyNb: vid=" << tapeFile.vid << " copyNb=" << (uint32_t) (tapeFile.copyNb);
      }
      copyNbToTape[tapeFile.copyNb] = tapeFile;
    }

    {
      const auto tapeItor = copyNbToTape.find(1);
      ASSERT_NE(copyNbToTape.end(), tapeItor);

      const auto tapeFile = tapeItor->second;
      ASSERT_EQ(copy1TapeVid, tapeFile.vid);
      ASSERT_EQ(1, tapeFile.copyNb);
    }

    {
      const auto tapeItor = copyNbToTape.find(2);
      ASSERT_NE(copyNbToTape.end(), tapeItor);

      const auto tapeFile = tapeItor->second;
      ASSERT_EQ(copy2TapeVid, tapeFile.vid);
      ASSERT_EQ(2, tapeFile.copyNb);
    }
  }

  // Queue the retrieve request
  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    scheduler.queueRetrieve("disk_instance", request, lc);
    scheduler.waitSchedulerDbSubthreadsComplete();
  }

  // Check that the retrieve request is queued
  {
    auto rqsts = scheduler.getPendingRetrieveJobs(lc);
    // We expect 1 tape with queued jobs
    ASSERT_EQ(1, rqsts.size());
    // We expect the queue to contain 1 job
    ASSERT_EQ(1, rqsts.cbegin()->second.size());
    // We expect the job to be single copy
    auto& job = rqsts.cbegin()->second.back();
    ASSERT_EQ(1, job.tapeCopies.size());
    // Check the remote target
    ASSERT_EQ("dstURL", job.request.dstURL);
    // Check the archive file ID
    ASSERT_EQ(archiveFileId, job.request.archiveFileID);

    // Check that we can retrieve jobs by VID
    // Get the vid from the above job and submit a separate request for the same vid
    auto vid = rqsts.begin()->second.back().tapeCopies.begin()->first;
    auto rqsts_vid = scheduler.getPendingRetrieveJobs(vid, lc);
    // same tests as above
    ASSERT_EQ(1, rqsts_vid.size());
    auto& job_vid = rqsts_vid.back();
    ASSERT_EQ(1, job_vid.tapeCopies.size());
    ASSERT_EQ("dstURL", job_vid.request.dstURL);
    ASSERT_EQ(archiveFileId, job_vid.request.archiveFileID);
  }

  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount.get()->getMountType());
    std::unique_ptr<cta::RetrieveMount> retrieveMount;
    retrieveMount.reset(dynamic_cast<cta::RetrieveMount*>(mount.release()));
    ASSERT_NE(nullptr, retrieveMount.get());
    std::unique_ptr<cta::RetrieveJob> retrieveJob;
    auto jobBatch = retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(1, jobBatch.size());
    retrieveJob.reset(jobBatch.front().release());
    ASSERT_NE(nullptr, retrieveJob.get());
    retrieveJob->asyncSetSuccessful();
    std::queue<std::unique_ptr<cta::RetrieveJob>> jobQueue;
    jobQueue.push(std::move(retrieveJob));
    retrieveMount->setJobBatchTransferred(jobQueue, lc);
    jobBatch = retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, jobBatch.size());
  }
}

TEST_P(SchedulerTest, archive_and_retrieve_failure) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  uint64_t archiveFileId;
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Check that we have the file in the queues
  // TODO: for this to work all the time, we need an index of all requests
  // (otherwise we miss the selected ones).
  // Could also be limited to querying by ID (global index needed)
  bool found = false;
  for (auto& tp : scheduler.getPendingArchiveJobs(lc)) {
    for (auto& req : tp.second) {
      if (req.archiveFileID == archiveFileId) {
        found = true;
      }
    }
  }
  ASSERT_TRUE(found);

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }

  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string driveName = "tape_drive";

  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    auto& osdb = getSchedulerDB();
    auto mi = osdb.getMountInfo(lc);
    SchedulerDatabase::TapeMountDecisionInfo& tmdi = *mi;
    scheduler.fillMountPolicyNamesForPotentialMounts(tmdi, lc);
    scheduler.getExistingAndNextMounts(tmdi, lc);
    ASSERT_EQ(1, mi->existingOrNextMounts.size());
    ASSERT_EQ("TapePool", mi->existingOrNextMounts.front().tapePool);
    ASSERT_EQ("TESTVID", mi->existingOrNextMounts.front().vid);
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_NE(nullptr, archiveJobBatch.front().get());
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 1;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, archiveJobBatch.size());
    archiveMount->complete();
  }

  {
    // Emulate the the reporter process reporting successful transfer to tape to the disk system
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_NE(0, jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
    ASSERT_EQ(0, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  }

  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    request.errorReportURL = "null:";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    scheduler.queueRetrieve("disk_instance", request, lc);
    scheduler.waitSchedulerDbSubthreadsComplete();
  }

  // Try mounting the tape twice
  for (int mountPass = 0; mountPass < 2; ++mountPass) {
    // Check that the retrieve request is queued
    {
      auto rqsts = scheduler.getPendingRetrieveJobs(lc);
      // We expect 1 tape with queued jobs
      ASSERT_EQ(1, rqsts.size());
      // We expect the queue to contain 1 job
      ASSERT_EQ(1, rqsts.cbegin()->second.size());
      // We expect the job to be single copy
      auto& job = rqsts.cbegin()->second.back();
      ASSERT_EQ(1, job.tapeCopies.size());
      // We expect the copy to be on the provided tape.
      ASSERT_TRUE(s_vid == job.tapeCopies.cbegin()->first);
      // Check the remote target
      ASSERT_EQ("dstURL", job.request.dstURL);
      // Check the archive file ID
      ASSERT_EQ(archiveFileId, job.request.archiveFileID);

      // Check that we can retrieve jobs by VID

      // Get the vid from the above job and submit a separate request for the same vid
      auto vid = rqsts.begin()->second.back().tapeCopies.begin()->first;
      auto rqsts_vid = scheduler.getPendingRetrieveJobs(vid, lc);
      // same tests as above
      ASSERT_EQ(1, rqsts_vid.size());
      auto& job_vid = rqsts_vid.back();
      ASSERT_EQ(1, job_vid.tapeCopies.size());
      ASSERT_TRUE(s_vid == job_vid.tapeCopies.cbegin()->first);
      ASSERT_EQ("dstURL", job_vid.request.dstURL);
      ASSERT_EQ(archiveFileId, job_vid.request.archiveFileID);
    }

    {
      // Emulate a tape server by asking for a mount and then a file
      std::unique_ptr<cta::TapeMount> mount;
      mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
      ASSERT_NE(nullptr, mount.get());
      ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount.get()->getMountType());
      std::unique_ptr<cta::RetrieveMount> retrieveMount;
      retrieveMount.reset(dynamic_cast<cta::RetrieveMount*>(mount.release()));
      ASSERT_NE(nullptr, retrieveMount.get());
      // The file should be retried three times for the same mount and 3 times on new mount
      // For objectstore, the requeueing on new mount after retries on the same mount does not happen
      // immediately as it does for the postgres backend.
      for (int i = 0; i < 3; ++i) {
        std::list<std::unique_ptr<cta::RetrieveJob>> retrieveJobList =
          retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
        if (!retrieveJobList.front().get()) {
          int __attribute__((__unused__)) debugI = i;
        }
        ASSERT_NE(0, retrieveJobList.size());
        // Validate we got the right file
        ASSERT_EQ(archiveFileId, retrieveJobList.front()->archiveFile.archiveFileID);
        // Simulate the transfer failing exactly as RecallReportPacker does: accumulate via
        // prepareFailTransfer() (in-memory only), then flush through RetrieveMount::failTransferBatch().
        retrieveJobList.front()->prepareFailTransfer("Retrieve failed (mount " + std::to_string(mountPass)
                                                     + ", attempt " + std::to_string(i) + ")");
        {
          std::vector<std::unique_ptr<cta::RetrieveJob>> failBatch;
          failBatch.push_back(std::move(retrieveJobList.front()));
          retrieveMount->failTransferBatch(failBatch, lc);
        }
      }
      if (mountPass == 1) {
        // Then the request should be gone
        ASSERT_EQ(0, retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc).size());
      }
    }  // end of retries
  }  // end of pass

  {
    // We expect the retrieve queue to be empty
    auto rqsts = scheduler.getPendingRetrieveJobs(lc);
    ASSERT_EQ(0, rqsts.size());
    // The failed queue should be empty
    auto retrieveJobFailedList = scheduler.getNextRetrieveJobsFailedBatch(10, lc);
    ASSERT_EQ(0, retrieveJobFailedList.size());
    // Emulate the reporter process
    auto jobsToReport = scheduler.getNextRetrieveJobsToReportBatch(10, lc);
    ASSERT_EQ(1, jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportRetrieveJobsBatch(jobsToReport, factory, timings, t, lc);
    ASSERT_EQ(0, scheduler.getNextRetrieveJobsToReportBatch(10, lc).size());
  }

  {
    // There should be no failed job as the report to the user was successful
    // We test that failing to report actually ends in a failed job in the
    // archive_and_retrieve_report_failure test
    auto retrieveJobFailedList = scheduler.getNextRetrieveJobsFailedBatch(10, lc);
    ASSERT_EQ(0, retrieveJobFailedList.size());
  }
}

TEST_P(SchedulerTest, retrieve_failure_same_mount_requeue_release) {
  using namespace cta;

  // A first transfer failure requeues the job pinned to its mount for a within-mount retry. The
  // pending-queue summary skips pinned rows, so if the session ends without re-popping the job,
  // no new mount would ever see it until the dead-mount pending-queue cleanup unpins it. The
  // report packer's end-of-session releaseSameMountRequeues() must make it claimable immediately.
  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  uint64_t archiveFileId;
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Create the environment for the migration to happen (library + tape)
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Library comment");
  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }
  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // Archive the file so it can be retrieved
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    std::unique_ptr<cta::TapeMount> mount(scheduler.getNextMount(s_libraryName, driveName, lc));
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount->getMountType());
    std::unique_ptr<cta::ArchiveMount> archiveMount(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    auto archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(1, archiveJobBatch.size());
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 1;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveMount->complete();
  }
  {
    // Report the successful archiving to the disk system
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_NE(0, jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
  }

  {
    // Queue the retrieve
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    request.errorReportURL = "null:";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    scheduler.queueRetrieve("disk_instance", request, lc);
    scheduler.waitSchedulerDbSubthreadsComplete();
  }

  {
    // Mount A pops the job and fails it once: the within-mount retry budget is not exhausted, so
    // failTransferBatch() requeues the job pinned to mount A.
    std::unique_ptr<cta::TapeMount> mount(scheduler.getNextMount(s_libraryName, driveName, lc));
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount->getMountType());
    std::unique_ptr<cta::RetrieveMount> retrieveMount(dynamic_cast<cta::RetrieveMount*>(mount.release()));
    ASSERT_NE(nullptr, retrieveMount.get());
    auto retrieveJobList = retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(1, retrieveJobList.size());
    retrieveJobList.front()->prepareFailTransfer("Retrieve failed (attempt 1)");
    std::vector<std::unique_ptr<cta::RetrieveJob>> failBatch;
    failBatch.push_back(std::move(retrieveJobList.front()));
    retrieveMount->failTransferBatch(failBatch, lc);

    // Pinned to mount A, the retry is invisible to the mount scheduler: no mount gets created.
    ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

    // End of session: the RecallReportPacker exit path releases the pin.
    retrieveMount->releaseSameMountRequeues(lc);
  }

  {
    // The next mount claims the retry immediately.
    std::unique_ptr<cta::TapeMount> mount(scheduler.getNextMount(s_libraryName, driveName, lc));
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount->getMountType());
    std::unique_ptr<cta::RetrieveMount> retrieveMount(dynamic_cast<cta::RetrieveMount*>(mount.release()));
    ASSERT_NE(nullptr, retrieveMount.get());
    auto retrieveJobList = retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(1, retrieveJobList.size());
    ASSERT_EQ(archiveFileId, retrieveJobList.front()->archiveFile.archiveFileID);
  }
}

TEST_P(SchedulerTest, archive_failure_same_mount_requeue_release) {
  using namespace cta;

  // Archive-side twin of retrieve_failure_same_mount_requeue_release above.
  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  uint64_t archiveFileId;
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Library comment");
  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }
  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // Mount A pops the job and fails it once: the within-mount retry budget is not exhausted, so
    // failTransferBatch() requeues the job pinned to mount A.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    std::unique_ptr<cta::TapeMount> mount(scheduler.getNextMount(s_libraryName, driveName, lc));
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount->getMountType());
    std::unique_ptr<cta::ArchiveMount> archiveMount(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    auto archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(1, archiveJobBatch.size());
    archiveJobBatch.front()->prepareFailTransfer("Archive failed (attempt 1)");
    std::vector<std::unique_ptr<cta::ArchiveJob>> failBatch;
    failBatch.push_back(std::move(archiveJobBatch.front()));
    archiveMount->failTransferBatch(failBatch, lc);

    // Pinned to mount A, the retry is invisible to the mount scheduler: no mount gets created.
    ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

    // End of session: the MigrationReportPacker exit path releases the pin.
    archiveMount->releaseSameMountRequeues(lc);
  }

  {
    // The next mount claims the retry immediately.
    std::unique_ptr<cta::TapeMount> mount(scheduler.getNextMount(s_libraryName, driveName, lc));
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount->getMountType());
    std::unique_ptr<cta::ArchiveMount> archiveMount(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    auto archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(1, archiveJobBatch.size());
    ASSERT_EQ(archiveFileId, archiveJobBatch.front()->archiveFile.archiveFileID);
  }
}

TEST_P(SchedulerTest, archive_and_retrieve_report_failure) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  uint64_t archiveFileId;
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Check that we have the file in the queues
  // TODO: for this to work all the time, we need an index of all requests
  // (otherwise we miss the selected ones).
  // Could also be limited to querying by ID (global index needed)
  bool found = false;
  for (auto& tp : scheduler.getPendingArchiveJobs(lc)) {
    for (auto& req : tp.second) {
      if (req.archiveFileID == archiveFileId) {
        found = true;
      }
    }
  }
  ASSERT_TRUE(found);

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }

  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string driveName = "tape_drive";

  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    auto& osdb = getSchedulerDB();
    auto mi = osdb.getMountInfo(lc);
    SchedulerDatabase::TapeMountDecisionInfo& tmdi = *mi;
    scheduler.fillMountPolicyNamesForPotentialMounts(tmdi, lc);
    scheduler.getExistingAndNextMounts(tmdi, lc);
    ASSERT_EQ(1, mi->existingOrNextMounts.size());
    ASSERT_EQ("TapePool", mi->existingOrNextMounts.front().tapePool);
    ASSERT_EQ("TESTVID", mi->existingOrNextMounts.front().vid);
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_NE(nullptr, archiveJobBatch.front().get());
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 1;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, archiveJobBatch.size());
    archiveMount->complete();
  }

  {
    // Emulate the reporter process reporting successful transfer to tape to the disk system
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_NE(0, jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
    ASSERT_EQ(0, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  }

  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    // Ends like an EOS error report URL, which receives the failure reason, but is still reported to the null reporter
    request.errorReportURL = "null:?mgm.errmsg=";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    scheduler.queueRetrieve("disk_instance", request, lc);
    scheduler.waitSchedulerDbSubthreadsComplete();
  }

  // Try mounting the tape twice
  for (int mountPass = 0; mountPass < 2; ++mountPass) {
    // Check that the retrieve request is queued
    {
      auto rqsts = scheduler.getPendingRetrieveJobs(lc);
      // We expect 1 tape with queued jobs
      ASSERT_EQ(1, rqsts.size());
      // We expect the queue to contain 1 job
      ASSERT_EQ(1, rqsts.cbegin()->second.size());
      // We expect the job to be single copy
      auto& job = rqsts.cbegin()->second.back();
      ASSERT_EQ(1, job.tapeCopies.size());
      // We expect the copy to be on the provided tape.
      ASSERT_TRUE(s_vid == job.tapeCopies.cbegin()->first);
      // Check the remote target
      ASSERT_EQ("dstURL", job.request.dstURL);
      // Check the archive file ID
      ASSERT_EQ(archiveFileId, job.request.archiveFileID);

      // Check that we can retrieve jobs by VID

      // Get the vid from the above job and submit a separate request for the same vid
      auto vid = rqsts.begin()->second.back().tapeCopies.begin()->first;
      auto rqsts_vid = scheduler.getPendingRetrieveJobs(vid, lc);
      // same tests as above
      ASSERT_EQ(1, rqsts_vid.size());
      auto& job_vid = rqsts_vid.back();
      ASSERT_EQ(1, job_vid.tapeCopies.size());
      ASSERT_TRUE(s_vid == job_vid.tapeCopies.cbegin()->first);
      ASSERT_EQ("dstURL", job_vid.request.dstURL);
      ASSERT_EQ(archiveFileId, job_vid.request.archiveFileID);
    }

    {
      // Emulate a tape server by asking for a mount and then a file
      std::unique_ptr<cta::TapeMount> mount;
      mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
      ASSERT_NE(nullptr, mount.get());
      ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount.get()->getMountType());
      std::unique_ptr<cta::RetrieveMount> retrieveMount;
      retrieveMount.reset(dynamic_cast<cta::RetrieveMount*>(mount.release()));
      ASSERT_NE(nullptr, retrieveMount.get());
      // The file should be retried three times
      for (int i = 0; i < 3; ++i) {
        std::list<std::unique_ptr<cta::RetrieveJob>> retrieveJobList =
          retrieveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
        if (!retrieveJobList.front().get()) {
          int __attribute__((__unused__)) debugI = i;
        }
        ASSERT_NE(0, retrieveJobList.size());
        // Validate we got the right file
        ASSERT_EQ(archiveFileId, retrieveJobList.front()->archiveFile.archiveFileID);
        // Simulate the transfer failing exactly as RecallReportPacker does: accumulate via
        // prepareFailTransfer() (in-memory only), then flush through RetrieveMount::failTransferBatch().
        // The reason embeds a URL with a capability, which the failure report must redact.
        retrieveJobList.front()->prepareFailTransfer("Retrieve failed (mount " + std::to_string(mountPass)
                                                     + ", attempt " + std::to_string(i)
                                                     + ") on root://diskserver//file?cap.msg=secret");
        {
          std::vector<std::unique_ptr<cta::RetrieveJob>> failBatch;
          failBatch.push_back(std::move(retrieveJobList.front()));
          retrieveMount->failTransferBatch(failBatch, lc);
        }
      }
      if (mountPass == 1) {
        // Then the request should be gone
        ASSERT_EQ(0, retrieveMount->getNextJobBatch(1, 1, lc).size());
      }
    }  // end of retries
  }  // end of pass

  {
    // We expect the retrieve queue to be empty
    auto rqsts = scheduler.getPendingRetrieveJobs(lc);
    ASSERT_EQ(0, rqsts.size());
    // The failed queue should be empty
    auto retrieveJobFailedList = scheduler.getNextRetrieveJobsFailedBatch(10, lc);
    ASSERT_EQ(0, retrieveJobFailedList.size());
    // The failure should be on the jobs to report queue. Fetched at the SchedulerDatabase level
    // (rather than via scheduler.getNextRetrieveJobsToReportBatch(), which wraps each job in a
    // cta::RetrieveJob whose underlying SchedulerDatabase::RetrieveJob is private) so the raw
    // pointer can be fed into failRetrieveJobBatchReport() below.
    auto& db = getSchedulerDB();
    auto retrieveJobToReportList = db.getNextRetrieveJobsToReportBatch(10, lc);
    ASSERT_EQ(1u, retrieveJobToReportList.size());
    // The report carries the latest failure, without the capability in the URL query string. Built
    // from the same inputs RetrieveJob::exceptionThrowingReportURL() feeds to the helper for a
    // FailureReport.
    const std::string reportURL =
      cta::disk_system::failureReportURL(retrieveJobToReportList.front()->retrieveRequest.errorReportURL,
                                         retrieveJobToReportList.front()->errorMessageLog);
    const std::string urlPrefix = "null:?mgm.errmsg=";
    ASSERT_TRUE(reportURL.starts_with(urlPrefix)) << reportURL;
    const std::string reportedFailure = cta::utils::base64decode(reportURL.substr(urlPrefix.size()));
    EXPECT_NE(std::string::npos,
              reportedFailure.find("Retrieve failed (mount 1, attempt 2) on root://diskserver//file"))
      << reportedFailure;
    EXPECT_EQ(std::string::npos, reportedFailure.find("cap.msg")) << reportedFailure;
    // Fail the report exactly as Scheduler::reportRetrieveJobsBatch() does under pgsched:
    // accumulate via prepareFailReport() (in-memory only), then flush through
    // RelationalDB::failRetrieveJobBatchReport().
    retrieveJobToReportList.front()->prepareFailReport("Report failed once");
    {
      std::vector<cta::SchedulerDatabase::RetrieveJob*> failBatch {retrieveJobToReportList.front().get()};
      db.failRetrieveJobBatchReport(failBatch, lc);
    }
    // Job should still be on the report queue
    retrieveJobToReportList = db.getNextRetrieveJobsToReportBatch(10, lc);
    ASSERT_EQ(1u, retrieveJobToReportList.size());
    // Fail the report again
    retrieveJobToReportList.front()->prepareFailReport("Report failed twice");
    {
      std::vector<cta::SchedulerDatabase::RetrieveJob*> failBatch {retrieveJobToReportList.front().get()};
      db.failRetrieveJobBatchReport(failBatch, lc);
    }
    // Job should be gone from the report queue
    retrieveJobToReportList = db.getNextRetrieveJobsToReportBatch(10, lc);
    ASSERT_EQ(0u, retrieveJobToReportList.size());
  }

  {
    // There should be one failed job
    auto retrieveJobFailedList = scheduler.getNextRetrieveJobsFailedBatch(10, lc);
    ASSERT_EQ(1, retrieveJobFailedList.size());
  }
}

#ifdef CTA_PGSCHED
// Exercises Scheduler::reportArchiveJobsBatch()'s pgsched failure-accumulation path, which no
// other test reaches: archive_and_retrieve_report_failure (above) fails the report by calling
// SchedulerDatabase::RetrieveJob::reportFailed() directly on the DB-level job, bypassing
// Scheduler::report{Archive,Retrieve}JobsBatch() entirely, so it never populates/flushes that
// function's local pgschedFailedReports accumulator or calls failArchiveJobBatchReport() /
// failRetrieveJobBatchReport(). Here the failure is injected the way this file already does
// elsewhere (see retrieve_non_existing_file / retry_archive_until_max_reached's "test://..."
// URLs): a report URL matching neither the EOS nor the Null regex in
// disk/DiskReporterFactory.cpp makes createDiskReporter() throw, landing both jobs in
// pgschedFailedReports instead of the #else/objectstore per-job reportFailed() call.
TEST_P(SchedulerTest, archive_report_failure_batch_pgsched) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  // Queue two archive requests whose success-report URL is deliberately unparsable.
  for (int i = 0; i < 2; ++i) {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file" + std::to_string(i);
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID" + std::to_string(i);
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL" + std::to_string(i);
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "test://unparsable-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    const uint64_t archiveFileId =
      scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // Emulate a tape server: mount, transfer both files, report them transferred to tape.
    std::unique_ptr<cta::TapeMount> mount;
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(2, 300 * 1000 * 1000, lc);
    ASSERT_EQ(2, archiveJobBatch.size());
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    uint64_t fSeq = 1;
    for (auto& job : archiveJobBatch) {
      job->tapeFile.blockId = fSeq;
      job->tapeFile.fSeq = fSeq;
      job->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
      job->tapeFile.fileSize = job->archiveFile.fileSize;
      job->tapeFile.copyNb = 1;
      job->validate();
      sDBarchiveJobBatch.emplace(std::move(job));
      ++fSeq;
    }
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    ASSERT_EQ(0u, failedToReportArchiveJobs.size());
    archiveMount->complete();
  }

  disk::DiskReporterFactory factory;

  // First report attempt: both jobs' disk reporter fails to launch. reportArchiveJobsBatch()
  // must not propagate the failure, and - since totalReportRetries=1 is under the default
  // maxReportRetries=2 (schedulerdb::ArchiveRequest::REPORT_RETRIES) - both jobs must come back
  // requeued for another report attempt, not yet in the failed queue. This is the "under budget"
  // bucket of ArchiveJobQueueRow::failReportBatchRequeue().
  {
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_EQ(2u, jobsToReport.size());
    log::TimingList timings;
    utils::Timer t;
    EXPECT_NO_THROW(scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc));
  }
  // Not failed yet. The requeue itself is proven by the second attempt's fetch below - a fetch
  // here would FLAG the jobs (IS_REPORTING = TRUE) and discard them, starving that second fetch.
  ASSERT_EQ(0u, scheduler.getArchiveJobsFailedSummary(lc).totalFiles);

  // Second report attempt: the fetch returning both requeued jobs proves the first attempt's
  // "under budget" requeue; then totalReportRetries reaches 2 == maxReportRetries for both jobs
  // within the SAME batched call - the "exceeded" bucket of
  // ArchiveJobQueueRow::failReportBatchExceedRetries() - moving both to ARCHIVE_FAILED_QUEUE
  // together, confirming the batch call (not per-job reportFailed()) handled them.
  {
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_EQ(2u, jobsToReport.size());
    log::TimingList timings;
    utils::Timer t;
    EXPECT_NO_THROW(scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc));
  }
  ASSERT_EQ(0u, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  ASSERT_EQ(2u, scheduler.getArchiveJobsFailedSummary(lc).totalFiles);
}

// Retrieve-side mirror of archive_report_failure_batch_pgsched above: exercises
// Scheduler::reportRetrieveJobsBatch()'s pgsched failure-accumulation path
// (prepareFailReport() + one batched failRetrieveJobBatchReport() call), which - like the
// archive side - no other test reaches.
TEST_P(SchedulerTest, retrieve_report_failure_batch_pgsched) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  disk::DiskReporterFactory factory;

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  // Archive two files (with a GOOD report URL) so they are actually on tape and retrievable.
  std::vector<uint64_t> archiveFileIds;
  for (int i = 0; i < 2; ++i) {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file" + std::to_string(i);
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID" + std::to_string(i);
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL" + std::to_string(i);
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    const uint64_t archiveFileId =
      scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
    archiveFileIds.push_back(archiveFileId);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  {
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    std::unique_ptr<cta::TapeMount> mount;
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(2, 300 * 1000 * 1000, lc);
    ASSERT_EQ(2, archiveJobBatch.size());
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    uint64_t fSeq = 1;
    for (auto& job : archiveJobBatch) {
      job->tapeFile.blockId = fSeq;
      job->tapeFile.fSeq = fSeq;
      job->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
      job->tapeFile.fileSize = job->archiveFile.fileSize;
      job->tapeFile.copyNb = 1;
      job->validate();
      sDBarchiveJobBatch.emplace(std::move(job));
      ++fSeq;
    }
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    ASSERT_EQ(0u, failedToReportArchiveJobs.size());
    archiveMount->complete();
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_EQ(2u, jobsToReport.size());
    log::TimingList archiveTimings;
    utils::Timer archiveTimer;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, archiveTimings, archiveTimer, lc);
    ASSERT_EQ(0u, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  }

  // Queue two retrieve requests for those files, with a deliberately unparsable success-report
  // URL (same mechanism as the archive-side test above).
  for (const auto archiveFileId : archiveFileIds) {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL" + std::to_string(archiveFileId);
    request.errorReportURL = "null:";
    request.retrieveReportURL = "test://unparsable-report-url";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    scheduler.queueRetrieve("disk_instance", request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  {
    // Emulate a tape server: mount, transfer both retrievals successfully.
    std::unique_ptr<cta::TapeMount> mount;
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount.get()->getMountType());
    std::unique_ptr<cta::RetrieveMount> retrieveMount;
    retrieveMount.reset(dynamic_cast<cta::RetrieveMount*>(mount.release()));
    ASSERT_NE(nullptr, retrieveMount.get());
    retrieveMount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);
    auto jobBatch = retrieveMount->getNextJobBatch(2, 300 * 1000 * 1000, lc);
    ASSERT_EQ(2u, jobBatch.size());
    std::queue<std::unique_ptr<cta::RetrieveJob>> jobQueue;
    for (auto& job : jobBatch) {
      job->asyncSetSuccessful();
      jobQueue.push(std::move(job));
    }
    retrieveMount->setJobBatchTransferred(jobQueue, lc);
  }

  // First report attempt: both jobs' disk reporter fails to launch - requeued, not yet failed
  // ("under budget" bucket, totalReportRetries=1 < default maxReportRetries=2).
  {
    auto jobsToReport = scheduler.getNextRetrieveJobsToReportBatch(10, lc);
    ASSERT_EQ(2u, jobsToReport.size());
    log::TimingList timings;
    utils::Timer t;
    EXPECT_NO_THROW(scheduler.reportRetrieveJobsBatch(jobsToReport, factory, timings, t, lc));
  }
  // Not failed yet. The requeue itself is proven by the second attempt's fetch below - a fetch
  // here would FLAG the jobs (IS_REPORTING = TRUE) and discard them, starving that second fetch.
  ASSERT_EQ(0u, scheduler.getNextRetrieveJobsFailedBatch(10, lc).size());

  // Second report attempt: the fetch returning both requeued jobs proves the first attempt's
  // "under budget" requeue; then totalReportRetries reaches 2 == maxReportRetries for both jobs
  // within the SAME batched call - the "exceeded" bucket - moving both to the failed queue
  // together.
  {
    auto jobsToReport = scheduler.getNextRetrieveJobsToReportBatch(10, lc);
    ASSERT_EQ(2u, jobsToReport.size());
    log::TimingList timings;
    utils::Timer t;
    EXPECT_NO_THROW(scheduler.reportRetrieveJobsBatch(jobsToReport, factory, timings, t, lc));
  }
  ASSERT_EQ(0u, scheduler.getNextRetrieveJobsToReportBatch(10, lc).size());
  ASSERT_EQ(2u, scheduler.getNextRetrieveJobsFailedBatch(10, lc).size());
}
#endif  // CTA_PGSCHED

TEST_P(SchedulerTest, retry_archive_until_max_reached) {
  using namespace cta;

  setupDefaultCatalogue();

  auto& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  uint64_t archiveFileId;
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, "1111");
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveErrorReportURL = "null:";
    request.archiveReportURL = "test://archive-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }

  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // Emulate a tape server by asking for a mount and then a file
    std::unique_ptr<cta::TapeMount> mount;
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    // The file should be retried twice
    for (int i = 0; i <= 1; i++) {
      std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobList =
        archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
      if (!archiveJobList.front().get()) {
        int __attribute__((__unused__)) debugI = i;
      }
      ASSERT_NE(0, archiveJobList.size());
      // Validate we got the right file
      ASSERT_EQ(archiveFileId, archiveJobList.front()->archiveFile.archiveFileID);
      // Simulate the transfer failing exactly as MigrationReportPacker does: accumulate via
      // prepareFailTransfer() (in-memory only), then flush through ArchiveMount::failTransferBatch().
      archiveJobList.front()->prepareFailTransfer("Archive failed");
      {
        std::vector<std::unique_ptr<cta::ArchiveJob>> failBatch;
        failBatch.push_back(std::move(archiveJobList.front()));
        archiveMount->failTransferBatch(failBatch, lc);
      }
    }
    // Then the request should be gone
    ASSERT_EQ(0, archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc).size());
  }
}

TEST_P(SchedulerTest, retrieve_non_existing_file) {
  using namespace cta;

  setupDefaultCatalogue();

  Scheduler& scheduler = getScheduler();

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);

  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = 12345;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    request.retrieveReportURL = "test://retrieve-report-url";
    ASSERT_THROW(scheduler.queueRetrieve("disk_instance", request, lc), cta::exception::Exception);
  }
}

TEST_P(SchedulerTest, showqueues) {
  using namespace cta;

  setupDefaultCatalogue();

  Scheduler& scheduler = getScheduler();

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);

  uint64_t archiveFileId __attribute__((unused));
  {
    // Queue an archive request.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, "1111");
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:archive-report-url";
    request.archiveErrorReportURL = "null:error-report-url";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // get the queues from scheduler
  auto queuesSummary = scheduler.getQueuesAndMountSummaries(lc);
  ASSERT_EQ(1, queuesSummary.size());
}

TEST_P(SchedulerTest, repack) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;
  setupDefaultCatalogue();

  Scheduler& scheduler = getScheduler();
  cta::catalogue::Catalogue& catalogue = getCatalogue();

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);

  using RepackInfo = cta::common::dataStructures::RepackInfo;
  using Status = cta::common::dataStructures::RepackInfo::Status;

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);

  common::dataStructures::SecurityIdentity cliId;
  cliId.host = "host";
  cliId.username = s_userName;
  std::string tape1 = "TAPE";

  {
    auto tape = getDefaultTape();
    tape.vid = tape1;
    tape.state = common::dataStructures::Tape::REPACKING;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(cliId, tape);
  }

  //The queueing of a repack request should fail if the tape to repack is not full
  cta::SchedulerDatabase::QueueRepackRequest qrr(tape1,
                                                 "file://" + tempDirectory.path(),
                                                 common::dataStructures::RepackInfo::Type::MoveOnly,
                                                 common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                 s_defaultRepackNoRecall,
                                                 0);
  ASSERT_THROW(scheduler.queueRepack(cliId, qrr, lc), cta::exception::UserError);
  //The queueing of a repack request in a vid that does not exist should throw an exception
  qrr.m_vid = "NOT_EXIST";
  ASSERT_THROW(scheduler.queueRepack(cliId, qrr, lc), cta::exception::UserError);

  catalogue.Tape()->setTapeFull(cliId, tape1, true);

  // Create and then cancel repack
  qrr.m_vid = tape1;
  scheduler.queueRepack(cliId, qrr, lc);
  {
    auto repacks = scheduler.getRepacks();
    ASSERT_EQ(1, repacks.size());
    auto repack = scheduler.getRepack(repacks.front().vid);
    ASSERT_EQ(tape1, repack.vid);
  }
  scheduler.cancelRepack(cliId, tape1, lc);
  ASSERT_EQ(0, scheduler.getRepacks().size());
  // Recreate a repack and get it moved to ToExpand
  std::string tape2 = "TAPE2";
  {
    auto tape = getDefaultTape();
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
    tape.vid = tape2;
    tape.state = common::dataStructures::Tape::REPACKING;
    tape.stateReason = "Test";
    tape.full = true;
    catalogue.Tape()->createTape(cliId, tape);
  }
  qrr.m_vid = tape2;
  scheduler.queueRepack(cliId, qrr, lc);
  {
    auto repacks = scheduler.getRepacks();
    ASSERT_EQ(1, repacks.size());
    auto repack = scheduler.getRepack(repacks.front().vid);
    ASSERT_EQ(tape2, repack.vid);
  }
  scheduler.promoteRepackRequestsToToExpand(lc, 2);
  {
    auto repacks = scheduler.getRepacks();
    ASSERT_EQ(1, std::count_if(repacks.begin(), repacks.end(), [](RepackInfo& r) {
                return r.status == Status::ToExpand;
              }));
    ASSERT_EQ(1, repacks.size());
  }
}

TEST_P(SchedulerTest, getNextRepackRequestToExpand) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;

  setupDefaultCatalogue();

  Scheduler& scheduler = getScheduler();
  catalogue::Catalogue& catalogue = getCatalogue();

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);

  common::dataStructures::SecurityIdentity cliId;
  cliId.host = "host";
  cliId.username = s_userName;
  std::string tape1 = "TAPE";
  {
    auto tape = getDefaultTape();
    tape.vid = tape1;
    tape.full = true;
    tape.state = common::dataStructures::Tape::REPACKING;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(cliId, tape);
  }

  //Queue the first repack request
  cta::SchedulerDatabase::QueueRepackRequest qrr(tape1,
                                                 "file://" + tempDirectory.path(),
                                                 common::dataStructures::RepackInfo::Type::MoveOnly,
                                                 common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                 s_defaultRepackNoRecall,
                                                 0);
  scheduler.queueRepack(cliId, qrr, lc);

  std::string tape2 = "TAPE2";

  {
    auto tape = getDefaultTape();
    tape.vid = tape2;
    tape.full = true;
    tape.state = common::dataStructures::Tape::REPACKING;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(cliId, tape);
  }

  //Queue the second repack request
  qrr.m_vid = tape2;
  qrr.m_repackType = common::dataStructures::RepackInfo::Type::AddCopiesOnly;
  scheduler.queueRepack(cliId, qrr, lc);

  //Test the repack request queued has status Pending
  ASSERT_EQ(scheduler.getRepack(tape1).status, common::dataStructures::RepackInfo::Status::Pending);
  ASSERT_EQ(scheduler.getRepack(tape2).status, common::dataStructures::RepackInfo::Status::Pending);

  //Change the repack request status to ToExpand
  scheduler.promoteRepackRequestsToToExpand(lc, 2);

  //Test the getNextRepackRequestToExpand method that is supposed to retrieve the previously first inserted request
  auto repackRequestToExpand1 = scheduler.getNextRepackRequestToExpand();
  //Check vid
  ASSERT_EQ(repackRequestToExpand1.get()->getRepackInfo().vid, tape1);
  //Check status changed from Pending to ToExpand
  ASSERT_EQ(repackRequestToExpand1.get()->getRepackInfo().status, common::dataStructures::RepackInfo::Status::ToExpand);
  ASSERT_EQ(repackRequestToExpand1.get()->getRepackInfo().type, common::dataStructures::RepackInfo::Type::MoveOnly);

  //Test the getNextRepackRequestToExpand method that is supposed to retrieve the previously second inserted request
  auto repackRequestToExpand2 = scheduler.getNextRepackRequestToExpand();

  //Check vid
  ASSERT_EQ(repackRequestToExpand2.get()->getRepackInfo().vid, tape2);
  //Check status changed from Pending to ToExpand
  ASSERT_EQ(repackRequestToExpand2.get()->getRepackInfo().status, common::dataStructures::RepackInfo::Status::ToExpand);
  ASSERT_EQ(repackRequestToExpand2.get()->getRepackInfo().type,
            common::dataStructures::RepackInfo::Type::AddCopiesOnly);

  auto nullRepackRequest = scheduler.getNextRepackRequestToExpand();
  ASSERT_EQ(nullRepackRequest, nullptr);
}

TEST_P(SchedulerTest, DISABLED_expandRepackRequest) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, DISABLED_expandRepackRequestRetrieveFailed) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, DISABLED_expandRepackRequestArchiveSuccess) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, DISABLED_expandRepackRequestArchiveFailed) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, expandRepackRequestRepackingTape) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;
  auto& catalogue = getCatalogue();
  auto& scheduler = getScheduler();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  cta::common::dataStructures::SecurityIdentity admin;
  admin.username = "admin_user_name";
  admin.host = "admin_host";

  //Create a logical library in the catalogue
  const bool logicalLibraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(admin,
                                                   s_libraryName,
                                                   logicalLibraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Create logical library");

  std::ostringstream ossVid;
  ossVid << s_vid << "_" << 1;
  std::string vid = ossVid.str();

  {
    auto tape = getDefaultTape();
    tape.vid = vid;
    tape.full = true;
    tape.state = common::dataStructures::Tape::REPACKING;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  //Create a storage class in the catalogue
  common::dataStructures::StorageClass storageClass;
  storageClass.name = s_storageClassName;
  storageClass.nbCopies = 2;
  storageClass.comment = "Create storage class";

  const std::string tapeDrive = "tape_drive";
  const uint64_t nbArchiveFilesPerTape = 10;
  const uint64_t archiveFileSize = 2 * 1000 * 1000 * 1000;

  //Simulate the writing of 10 files in 1 tape in the catalogue
  std::set<catalogue::TapeItemWrittenPointer> tapeFilesWrittenCopy1;
  {
    uint64_t archiveFileId = 1;
    std::string currentVid = vid;
    for (uint64_t j = 1; j <= nbArchiveFilesPerTape; ++j) {
      std::ostringstream diskFileId;
      diskFileId << (12345677 + archiveFileId);
      std::ostringstream diskFilePath;
      diskFilePath << "/public_dir/public_file_" << 1 << "_" << j;
      auto fileWrittenUP = std::make_unique<cta::catalogue::TapeFileWritten>();
      auto& fileWritten = *fileWrittenUP;
      fileWritten.archiveFileId = archiveFileId++;
      fileWritten.diskInstance = s_diskInstance;
      fileWritten.diskFileId = diskFileId.str();

      fileWritten.diskFileOwnerUid = PUBLIC_OWNER_UID;
      fileWritten.diskFileGid = PUBLIC_GID;
      fileWritten.size = archiveFileSize;
      fileWritten.checksumBlob.insert(cta::checksum::ADLER32, "1234");
      fileWritten.storageClassName = s_storageClassName;
      fileWritten.vid = currentVid;
      fileWritten.fSeq = j;
      fileWritten.blockId = j * 100;
      fileWritten.size = archiveFileSize;
      fileWritten.copyNb = 1;
      fileWritten.tapeDrive = tapeDrive;
      tapeFilesWrittenCopy1.emplace(fileWrittenUP.release());
    }
    //update the DB tape
    catalogue.TapeFile()->filesWrittenToTape(tapeFilesWrittenCopy1);
    tapeFilesWrittenCopy1.clear();
  }
  // Queue the repack request for a repacking tape
  // Should work
  {
    cta::SchedulerDatabase::QueueRepackRequest qrr(vid,
                                                   "file://" + tempDirectory.path(),
                                                   common::dataStructures::RepackInfo::Type::MoveOnly,
                                                   common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                   s_defaultRepackNoRecall,
                                                   0);
    ASSERT_NO_THROW(scheduler.queueRepack(admin, qrr, lc));
    scheduler.waitSchedulerDbSubthreadsComplete();

    log::TimingList tl;
    utils::Timer t;

    scheduler.promoteRepackRequestsToToExpand(lc, 2);
    scheduler.waitSchedulerDbSubthreadsComplete();

    auto repackRequestToExpand = scheduler.getNextRepackRequestToExpand();
    ASSERT_NE(nullptr, repackRequestToExpand);
  }
}

TEST_P(SchedulerTest, expandRepackRequestRepackingDisabledTape) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;
  auto& catalogue = getCatalogue();
  auto& scheduler = getScheduler();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  cta::common::dataStructures::SecurityIdentity admin;
  admin.username = "admin_user_name";
  admin.host = "admin_host";

  //Create a logical library in the catalogue
  const bool logicalLibraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(admin,
                                                   s_libraryName,
                                                   logicalLibraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Create logical library");

  std::ostringstream ossVid;
  ossVid << s_vid << "_" << 1;
  std::string vid = ossVid.str();

  {
    auto tape = getDefaultTape();
    tape.vid = vid;
    tape.full = true;
    tape.state = common::dataStructures::Tape::REPACKING_DISABLED;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  //Create a storage class in the catalogue
  common::dataStructures::StorageClass storageClass;
  storageClass.name = s_storageClassName;
  storageClass.nbCopies = 2;
  storageClass.comment = "Create storage class";

  const std::string tapeDrive = "tape_drive";
  const uint64_t nbArchiveFilesPerTape = 10;
  const uint64_t archiveFileSize = 2 * 1000 * 1000 * 1000;

  //Simulate the writing of 10 files in 1 tape in the catalogue
  std::set<catalogue::TapeItemWrittenPointer> tapeFilesWrittenCopy1;
  {
    uint64_t archiveFileId = 1;
    std::string currentVid = vid;
    for (uint64_t j = 1; j <= nbArchiveFilesPerTape; ++j) {
      std::ostringstream diskFileId;
      diskFileId << (12345677 + archiveFileId);
      std::ostringstream diskFilePath;
      diskFilePath << "/public_dir/public_file_" << 1 << "_" << j;
      auto fileWrittenUP = std::make_unique<cta::catalogue::TapeFileWritten>();
      auto& fileWritten = *fileWrittenUP;
      fileWritten.archiveFileId = archiveFileId++;
      fileWritten.diskInstance = s_diskInstance;
      fileWritten.diskFileId = diskFileId.str();

      fileWritten.diskFileOwnerUid = PUBLIC_OWNER_UID;
      fileWritten.diskFileGid = PUBLIC_GID;
      fileWritten.size = archiveFileSize;
      fileWritten.checksumBlob.insert(cta::checksum::ADLER32, "1234");
      fileWritten.storageClassName = s_storageClassName;
      fileWritten.vid = currentVid;
      fileWritten.fSeq = j;
      fileWritten.blockId = j * 100;
      fileWritten.size = archiveFileSize;
      fileWritten.copyNb = 1;
      fileWritten.tapeDrive = tapeDrive;
      tapeFilesWrittenCopy1.emplace(fileWrittenUP.release());
    }
    //update the DB tape
    catalogue.TapeFile()->filesWrittenToTape(tapeFilesWrittenCopy1);
    tapeFilesWrittenCopy1.clear();
  }
  // Queue the repack request for a repacking tape
  // Should work
  {
    cta::SchedulerDatabase::QueueRepackRequest qrr(vid,
                                                   "file://" + tempDirectory.path(),
                                                   common::dataStructures::RepackInfo::Type::MoveOnly,
                                                   common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                   s_defaultRepackNoRecall,
                                                   0);
    ASSERT_NO_THROW(scheduler.queueRepack(admin, qrr, lc));
    scheduler.waitSchedulerDbSubthreadsComplete();

    log::TimingList tl;
    utils::Timer t;

    scheduler.promoteRepackRequestsToToExpand(lc, 2);
    scheduler.waitSchedulerDbSubthreadsComplete();

    auto repackRequestToExpand = scheduler.getNextRepackRequestToExpand();
    ASSERT_NE(nullptr, repackRequestToExpand);
  }
}

TEST_P(SchedulerTest, expandRepackRequestBrokenTape) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;
  auto& catalogue = getCatalogue();
  auto& scheduler = getScheduler();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  cta::common::dataStructures::SecurityIdentity admin;
  admin.username = "admin_user_name";
  admin.host = "admin_host";

  //Create a logical library in the catalogue
  const bool logicalLibraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(admin,
                                                   s_libraryName,
                                                   logicalLibraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Create logical library");

  std::ostringstream ossVid;
  ossVid << s_vid << "_" << 1;
  std::string vid = ossVid.str();

  {
    auto tape = getDefaultTape();
    tape.vid = vid;
    tape.full = true;
    tape.state = common::dataStructures::Tape::BROKEN;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  {
    cta::SchedulerDatabase::QueueRepackRequest qrr(vid,
                                                   "file://" + tempDirectory.path(),
                                                   common::dataStructures::RepackInfo::Type::MoveOnly,
                                                   common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                   s_defaultRepackNoRecall,
                                                   0);
    ASSERT_THROW(scheduler.queueRepack(admin, qrr, lc), cta::exception::UserError);
    scheduler.waitSchedulerDbSubthreadsComplete();

    log::TimingList tl;
    utils::Timer t;

    scheduler.promoteRepackRequestsToToExpand(lc, 2);
    scheduler.waitSchedulerDbSubthreadsComplete();

    auto repackRequestToExpand = scheduler.getNextRepackRequestToExpand();
    ASSERT_EQ(nullptr, repackRequestToExpand);
  }
}

TEST_P(SchedulerTest, expandRepackRequestDisabledTape) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;
  auto& catalogue = getCatalogue();
  auto& scheduler = getScheduler();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  cta::common::dataStructures::SecurityIdentity admin;
  admin.username = "admin_user_name";
  admin.host = "admin_host";

  //Create a logical library in the catalogue
  const bool logicalLibraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(admin,
                                                   s_libraryName,
                                                   logicalLibraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Create logical library");

  std::ostringstream ossVid;
  ossVid << s_vid << "_" << 1;
  std::string vid = ossVid.str();

  {
    auto tape = getDefaultTape();
    tape.vid = vid;
    tape.full = true;
    tape.state = common::dataStructures::Tape::DISABLED;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  {
    cta::SchedulerDatabase::QueueRepackRequest qrr(vid,
                                                   "file://" + tempDirectory.path(),
                                                   common::dataStructures::RepackInfo::Type::MoveOnly,
                                                   common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                   s_defaultRepackNoRecall,
                                                   0);
    ASSERT_THROW(scheduler.queueRepack(admin, qrr, lc), cta::exception::UserError);
    scheduler.waitSchedulerDbSubthreadsComplete();

    log::TimingList tl;
    utils::Timer t;

    scheduler.promoteRepackRequestsToToExpand(lc, 2);
    scheduler.waitSchedulerDbSubthreadsComplete();

    auto repackRequestToExpand = scheduler.getNextRepackRequestToExpand();
    ASSERT_EQ(nullptr, repackRequestToExpand);
  }
}

TEST_P(SchedulerTest, expandRepackRequestActiveTape) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;
  auto& catalogue = getCatalogue();
  auto& scheduler = getScheduler();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  cta::common::dataStructures::SecurityIdentity admin;
  admin.username = "admin_user_name";
  admin.host = "admin_host";

  //Create a logical library in the catalogue
  const bool logicalLibraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(admin,
                                                   s_libraryName,
                                                   logicalLibraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Create logical library");

  std::ostringstream ossVid;
  ossVid << s_vid << "_" << 1;
  std::string vid = ossVid.str();

  {
    auto tape = getDefaultTape();
    tape.vid = vid;
    tape.full = true;
    tape.state = common::dataStructures::Tape::ACTIVE;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  {
    cta::SchedulerDatabase::QueueRepackRequest qrr(vid,
                                                   "file://" + tempDirectory.path(),
                                                   common::dataStructures::RepackInfo::Type::MoveOnly,
                                                   common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                   s_defaultRepackNoRecall,
                                                   0);
    ASSERT_THROW(scheduler.queueRepack(admin, qrr, lc), cta::exception::UserError);
    scheduler.waitSchedulerDbSubthreadsComplete();

    log::TimingList tl;
    utils::Timer t;

    scheduler.promoteRepackRequestsToToExpand(lc, 2);
    scheduler.waitSchedulerDbSubthreadsComplete();

    auto repackRequestToExpand = scheduler.getNextRepackRequestToExpand();
    ASSERT_EQ(nullptr, repackRequestToExpand);
  }
}

TEST_P(SchedulerTest, DISABLED_archiveReportMultipleAndQueueRetrievesWithActivities) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  // We want to virtually archive files on 10 different tapes that will be asked for by different activities.
  // Activity A will have a weight of .4, B 0.3, and this allows partially predicting the mount order for them:
  // (A or B) (the other) A B A B A (A or B) (the other) A.
  // We hence need to create files on 10 different tapes and recall them with the respective activities.
  std::map<size_t, uint64_t> archiveFileIds;
  // Generates a list of 10 numbers from 0 to 9
  const uint8_t NUMBER_OF_FILES = 10;
  for (auto i = 0; i < NUMBER_OF_FILES; i++) {
    // Queue several archive requests.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    diskFileInfo.path += std::to_string(i);
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.diskFileID += std::to_string(i);
    request.fileSize = 100 * 1000 * 1000;
    cta::common::dataStructures::RequesterIdentity requester;
    requester.name = s_userName;
    requester.group = "userGroup";
    request.requester = requester;
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    archiveFileIds[i] =
      scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileIds[i], s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // Check that we have the files in the queues
  // TODO: for this to work all the time, we need an index of all requests
  // (otherwise we miss the selected ones).
  // Could also be limited to querying by ID (global index needed)
  std::map<size_t, bool> found;
  for (auto& tp : scheduler.getPendingArchiveJobs(lc)) {
    for (auto& req : tp.second) {
      for (auto i = 0; i < NUMBER_OF_FILES; i++) {
        if (req.archiveFileID == archiveFileIds.at(i)) {
          found[i] = true;
        }
      }
    }
  }
  for (auto i = 0; i < NUMBER_OF_FILES; i++) {
    ASSERT_NO_THROW(found.at(i));
    ASSERT_TRUE(found.at(i));
  }

  // Create the environment for the migrations to happen (library + tapes)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }
  const std::string driveName = "tape_drive";
  for (auto i = 0; i < NUMBER_OF_FILES; i++) {
    auto tape = getDefaultTape();
    std::string vid = s_vid + std::to_string(i);
    tape.vid = vid;
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
    catalogue.Tape()->tapeLabelled(vid, driveName);
  }

  {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    for (auto i = 0; i < NUMBER_OF_FILES; i++) {
      (void) i;  // ignore unused variable
      mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
      ASSERT_NE(nullptr, mount.get());
      ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount.get()->getMountType());
      auto& osdb = getSchedulerDB();
      auto mi = osdb.getMountInfo(lc);
      ASSERT_EQ(1, mi->existingOrNextMounts.size());
      ASSERT_EQ("TapePool", mi->existingOrNextMounts.front().tapePool);
      std::unique_ptr<cta::ArchiveMount> archiveMount;
      archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
      ASSERT_NE(nullptr, archiveMount.get());
      std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch = archiveMount->getNextJobBatch(1, 1, lc);
      ASSERT_NE(nullptr, archiveJobBatch.front().get());
      ASSERT_EQ(1, archiveJobBatch.size());
      std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
      archiveJob->tapeFile.blockId = 1;
      archiveJob->tapeFile.fSeq = 1;
      archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
      archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
      archiveJob->tapeFile.copyNb = 1;
      archiveJob->validate();
      std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
      std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
      std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
      sDBarchiveJobBatch.emplace(std::move(archiveJob));
      archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
      // Mark the tape full so we get one file per tape.
      archiveMount->setTapeFull();
      archiveMount->complete();
    }
  }

  {
    // Emulate the reporter process reporting successful transfer to tape to the disk system
    // The jobs get reported by tape, so we need to report 10*1 file (one per tape).
    for (auto i = 0; i < NUMBER_OF_FILES; i++) {
      auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
      ASSERT_EQ(1, jobsToReport.size());
      disk::DiskReporterFactory factory;
      log::TimingList timings;
      utils::Timer t;
      scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
    }
    ASSERT_EQ(0, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  }

  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    for (auto i = 0; i < NUMBER_OF_FILES; i++) {
      cta::common::dataStructures::RetrieveRequest request;
      request.archiveFileID = archiveFileIds.at(i);
      request.creationLog = creationLog;
      request.diskFileInfo = diskFileInfo;
      request.dstURL = "dstURL";
      request.requester.name = s_userName;
      request.requester.group = "userGroup";
      if (i < 6) {
        request.activity = "A";
      } else {
        request.activity = "B";
      }
      scheduler.queueRetrieve(s_diskInstance, request, lc);
    }
    scheduler.waitSchedulerDbSubthreadsComplete();
  }

  // Check that the retrieve requests are queued
  {
    auto rqsts = scheduler.getPendingRetrieveJobs(lc);
    // We expect 10 tape with queued jobs
    ASSERT_EQ(10, rqsts.size());
    // We expect each queue to contain 1 job
    for (auto& q : rqsts) {
      ASSERT_EQ(1, q.second.size());
      // We expect the job to be single copy
      auto& job = q.second.back();
      ASSERT_EQ(1, job.tapeCopies.size());
      // Check the remote target
      ASSERT_EQ("dstURL", job.request.dstURL);
    }
    // We expect each tape to be seen
    for (auto i = 0; i < NUMBER_OF_FILES; i++) {
      ASSERT_NO_THROW(rqsts.at(s_vid + std::to_string(i)));
    }
  }

  enum ExpectedActivity { Unknown, A, B };

  std::vector<ExpectedActivity> expectedActivities = {Unknown, Unknown, A, B, A, B, A, Unknown, Unknown, A};
  size_t i = 0;
  for (auto ea : expectedActivities) {
    // Emulate a tape server by asking for a mount and then a file (and succeed the transfer)
    std::unique_ptr<cta::TapeMount> mount;
    std::string drive = "drive";
    drive += std::to_string(++i);
    mount.reset(scheduler.getNextMount(s_libraryName, drive, lc).release());
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::Retrieve, mount.get()->getMountType());
    ASSERT_TRUE((bool) mount.get()->getActivity());
    if (ea != Unknown) {
      std::string expectedActivity(ea == A ? "A" : "B"), activity(mount.get()->getActivity().value());
      ASSERT_EQ(expectedActivity, activity);
    }
    std::unique_ptr<cta::RetrieveMount> retrieveMount;
    retrieveMount.reset(dynamic_cast<cta::RetrieveMount*>(mount.release()));
    ASSERT_NE(nullptr, retrieveMount.get());
    std::unique_ptr<cta::RetrieveJob> retrieveJob;
    auto jobBatch = retrieveMount->getNextJobBatch(1, 1, lc);
    ASSERT_EQ(1, jobBatch.size());
    retrieveJob.reset(jobBatch.front().release());
    ASSERT_NE(nullptr, retrieveJob.get());
    retrieveJob->asyncSetSuccessful();
    std::queue<std::unique_ptr<cta::RetrieveJob>> jobQueue;
    jobQueue.push(std::move(retrieveJob));
    retrieveMount->setJobBatchTransferred(jobQueue, lc);
    jobBatch = retrieveMount->getNextJobBatch(1, 1, lc);
    ASSERT_EQ(0, jobBatch.size());
  }
}

// Regression test for the --justaddcopies crash: RetrieveRequest::setActiveCopyNumber() used to
// require a Job entry for the active (source) copy number, which AddCopiesOnly never creates -
// see that function's own comment. Every subrequest hit "Active job or tape file not found for
// the given copy number", caught internally by RepackRequest::addSubrequestsAndUpdateStats()'s
// per-subrequest try/catch (so expandRepackRequest() itself never throws either way - the
// assertion that actually catches the bug is on the repack's own failure count, not on
// expandRepackRequest() throwing).
TEST_P(SchedulerTest, expandRepackRequestAddCopiesOnly) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;

  auto& catalogue = getCatalogue();
  auto& scheduler = getScheduler();

  setupDefaultCatalogue();
  catalogue.DiskInstance()->createDiskInstance({"user", "host"}, "diskInstance", "no comment");
  catalogue.DiskInstanceSpace()->createDiskInstanceSpace({"user", "host"},
                                                         "diskInstanceSpace",
                                                         "diskInstance",
                                                         "eos:ctaeos:default",
                                                         10,
                                                         "no comment");
  catalogue.DiskSystem()->createDiskSystem({"user", "host"},
                                           "repackBuffer",
                                           "diskInstance",
                                           "diskInstanceSpace",
                                           tempDirectory.path(),
                                           10L * 1000 * 1000 * 1000,
                                           15 * 60,
                                           "no comment");

  // StringLogger, not DummyLogger: a per-subrequest creation failure is caught and tallied inside
  // addSubrequestsAndUpdateStats(), so the exception message only exists in the log - dumped below
  // when the failure counter is non-zero, since that assertion failing is otherwise undebuggable
  // from CI output.
  log::StringLogger dl("dummy", "expandRepackRequestAddCopiesOnly", log::DEBUG);
  log::LogContext lc(dl);

  cta::common::dataStructures::SecurityIdentity admin;
  admin.username = "admin_user_name";
  admin.host = "admin_host";

  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(admin,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Create logical library");

  // setupDefaultCatalogue() only configures 1 copy/1 archive route - AddCopiesOnly needs a
  // genuinely missing copy to add, so bump the storage class to 2 copies and configure where the
  // new one goes.
  catalogue.StorageClass()->modifyStorageClassNbCopies(admin, s_storageClassName, 2);
  const std::string secondTapePool = "TapePool2";
  catalogue.TapePool()
    ->createTapePool(admin, secondTapePool, s_vo, 1, std::nullopt, std::vector<std::string>(), "second tape pool");
  catalogue.ArchiveRoute()->createArchiveRoute(admin,
                                               s_storageClassName,
                                               2,
                                               common::dataStructures::ArchiveRouteType::DEFAULT,
                                               secondTapePool,
                                               "second archive route");

  {
    auto tape = getDefaultTape();
    tape.full = true;
    tape.state = common::dataStructures::Tape::REPACKING;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  const std::string tapeDrive = "tape_drive";
  const uint64_t archiveFileSize = 1000;
  checksum::ChecksumBlob checksumBlob;
  checksumBlob.insert(cta::checksum::ADLER32, "1234");
  {
    auto fileWrittenUP = std::make_unique<cta::catalogue::TapeFileWritten>();
    auto& fileWritten = *fileWrittenUP;
    fileWritten.archiveFileId = 1;
    fileWritten.diskInstance = s_diskInstance;
    fileWritten.diskFileId = "12345678";
    fileWritten.diskFileOwnerUid = PUBLIC_OWNER_UID;
    fileWritten.diskFileGid = PUBLIC_GID;
    fileWritten.size = archiveFileSize;
    fileWritten.checksumBlob = checksumBlob;
    fileWritten.storageClassName = s_storageClassName;
    fileWritten.vid = s_vid;
    fileWritten.fSeq = 1;
    fileWritten.blockId = 100;
    fileWritten.copyNb = 1;
    fileWritten.tapeDrive = tapeDrive;
    std::set<catalogue::TapeItemWrittenPointer> tapeFilesWritten;
    tapeFilesWritten.emplace(fileWrittenUP.release());
    catalogue.TapeFile()->filesWrittenToTape(tapeFilesWritten);
  }

  scheduler.waitSchedulerDbSubthreadsComplete();

  // no-recall sidesteps selectBestVid4Retrieve's tape-state machinery, but it also FILTERS the
  // expansion down to files actually present in the buffer (expandRepackRequest() drops everything
  // else before any counting) - so the file must genuinely be staged, with its exact catalogue
  // size, or the expansion is empty and the assertions below are meaningless. The staged file
  // takes the user-provided path, which still exercises everything under test: AddCopiesOnly
  // still excludes the recalled copy from the destination set, so setActiveCopyNumber() still runs
  // with an empty m_jobs (the crash under regression test), and makeJobRow() must still produce
  // real retry limits.
  bool noRecall = true;
  std::string pathRepackBuffer = "file://" + tempDirectory.path();
  tempDirectory.append("/" + s_vid);
  tempDirectory.mkdir();
  {
    // Expansion matches buffer files by zero-padded fSeq name and requires size == catalogue size.
    std::ofstream stagedFile(tempDirectory.path() + "/000000001", std::ios::binary);
    const std::string content(archiveFileSize, 'X');
    stagedFile << content;
  }
  cta::SchedulerDatabase::QueueRepackRequest qrr(s_vid,
                                                 pathRepackBuffer,
                                                 common::dataStructures::RepackInfo::Type::AddCopiesOnly,
                                                 common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                 noRecall,
                                                 0);
  scheduler.queueRepack(admin, qrr, lc);
  scheduler.waitSchedulerDbSubthreadsComplete();

  scheduler.promoteRepackRequestsToToExpand(lc, 2);
  scheduler.waitSchedulerDbSubthreadsComplete();
  auto repackRequestToExpand = scheduler.getNextRepackRequestToExpand();
  log::TimingList tl;
  utils::Timer t;
  ASSERT_NO_THROW(scheduler.expandRepackRequest(*repackRequestToExpand, tl, t, lc));

  // Before the fix: setActiveCopyNumber() threw for the one file above, caught internally and
  // counted as a creation failure - failedToCreateArchiveReq would be 1 (one missing copy) and
  // the subrequest never created. After the fix: the subrequest is created successfully, through
  // the user-provided (no-recall) path.
  auto repackInfo = scheduler.getRepack(s_vid);
  ASSERT_EQ(0, repackInfo.failedToCreateArchiveReq) << "subrequest creation failed - scheduler log:\n" << dl.getLog();
  ASSERT_EQ(1, repackInfo.totalFilesToArchive);
  ASSERT_EQ(1, repackInfo.userProvidedFiles);

  // Regression check for a related bug in the same fix: m_jobs (one entry per archive copy to
  // create) is empty for AddCopiesOnly - the missing copy has no existing tape file for
  // initialize() to build a job from - and RetrieveRequest::makeJobRow() used to set the retry
  // limits only from m_jobs's first entry, leaving an empty-m_jobs row at the queue row default of
  // 0. A real retry budget must still be set regardless. A no-recall/user-provided row is inserted
  // straight into the ACTIVE queue (see insertBatch()'s isNoRecallRepack switch), not PENDING.
  auto* dbWrapper = dynamic_cast<cta::RelationalDBTestWrapper*>(&getSchedulerDB());
  ASSERT_NE(nullptr, dbWrapper);
  {
    auto conn = dbWrapper->getRelationalDB().getConn();
    auto stmt = conn.createStmt("SELECT MAX_TOTAL_RETRIES, MAX_RETRIES_WITHIN_MOUNT, MAX_REPORT_RETRIES, "
                                "ALTERNATE_VIDS, ALTERNATE_COPY_NBS, ALTERNATE_FSEQS, ALTERNATE_BLOCK_IDS "
                                "FROM REPACK_RETRIEVE_ACTIVE_QUEUE WHERE ARCHIVE_FILE_ID = 1");
    auto rset = stmt.executeQuery();
    ASSERT_TRUE(rset.next());
    ASSERT_GT(rset.columnUint64("MAX_TOTAL_RETRIES"), 0u);
    ASSERT_GT(rset.columnUint64("MAX_RETRIES_WITHIN_MOUNT"), 0u);
    ASSERT_GT(rset.columnUint64("MAX_REPORT_RETRIES"), 0u);
    EXPECT_TRUE(rset.columnIsNull("ALTERNATE_VIDS"));
    EXPECT_TRUE(rset.columnIsNull("ALTERNATE_COPY_NBS"));
    EXPECT_TRUE(rset.columnIsNull("ALTERNATE_FSEQS"));
    EXPECT_TRUE(rset.columnIsNull("ALTERNATE_BLOCK_IDS"));
  }
}

TEST_P(SchedulerTest, DISABLED_expandRepackRequestShouldFailIfArchiveRouteMissing) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, DISABLED_expandRepackRequestMoveAndAddCopies) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, DISABLED_cancelRepackRequest) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, DISABLED_getNextMountEmptyArchiveForRepackIfNbFilesQueuedIsLessThan2TimesMinFilesWarrantAMount) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, getNextMountTapeStatesThatShouldNotReturnAMount) {
  //Queue 2 archive requests in two different logical libraries
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);

  auto tape = getDefaultTape();
  { catalogue.Tape()->createTape(s_adminOnAdminHost, tape); }

  const std::string driveName = "tape_drive";

  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
  }

  uint64_t archiveFileId;

  // Queue an archive request.
  cta::common::dataStructures::EntryLog creationLog;
  creationLog.host = "host2";
  creationLog.time = 0;
  creationLog.username = "admin1";
  cta::common::dataStructures::DiskFileInfo diskFileInfo;
  diskFileInfo.gid = GROUP_2;
  diskFileInfo.owner_uid = CMS_USER;
  diskFileInfo.path = "path/to/file";
  cta::common::dataStructures::ArchiveRequest request;
  request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
  request.creationLog = creationLog;
  request.diskFileInfo = diskFileInfo;
  request.diskFileID = "diskFileID";
  request.fileSize = 100 * 1000 * 1000;
  cta::common::dataStructures::RequesterIdentity requester;
  requester.name = s_userName;
  requester.group = "userGroup";
  request.requester = requester;
  request.srcURL = "srcURL";
  request.storageClass = s_storageClassName;
  request.archiveReportURL = "null:";
  request.archiveErrorReportURL = "null:";
  archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
  scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);

  scheduler.waitSchedulerDbSubthreadsComplete();

  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::BROKEN,
                                    std::nullopt,
                                    std::string("Test"));
  ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::ACTIVE,
                                    common::dataStructures::Tape::BROKEN,
                                    std::nullopt);
  ASSERT_NE(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::EXPORTED,
                                    std::nullopt,
                                    std::string("Test"));
  ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::ACTIVE,
                                    common::dataStructures::Tape::EXPORTED,
                                    std::nullopt);
  ASSERT_NE(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::REPACKING_DISABLED,
                                    std::nullopt,
                                    std::string("Test"));
  ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::ACTIVE,
                                    common::dataStructures::Tape::REPACKING_DISABLED,
                                    std::nullopt);
  ASSERT_NE(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::DISABLED,
                                    std::nullopt,
                                    std::string("Test"));
  ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::ACTIVE,
                                    common::dataStructures::Tape::DISABLED,
                                    std::nullopt);
  ASSERT_NE(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

  {
    std::unique_ptr<cta::TapeMount> mount;
    mount.reset(scheduler.getNextMount(s_libraryName, driveName, lc).release());
    ASSERT_NE(nullptr, mount.get());
    std::unique_ptr<cta::ArchiveMount> archiveMount;
    archiveMount.reset(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    std::list<std::unique_ptr<cta::ArchiveJob>> archiveJobBatch =
      archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_NE(nullptr, archiveJobBatch.front().get());
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 1;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveJobBatch = archiveMount->getNextJobBatch(1, 100 * 1000 * 1000, lc);
    ASSERT_EQ(0, archiveJobBatch.size());
    archiveMount->complete();
  }

  //Queue a retrieve request for the archived file
  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    scheduler.queueRetrieve(s_diskInstance, request, lc);
    scheduler.waitSchedulerDbSubthreadsComplete();
  }
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::BROKEN,
                                    std::nullopt,
                                    std::string("Test"));
  ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::ACTIVE,
                                    common::dataStructures::Tape::BROKEN,
                                    std::nullopt);
  ASSERT_NE(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::EXPORTED,
                                    std::nullopt,
                                    std::string("Test"));
  ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::ACTIVE,
                                    common::dataStructures::Tape::EXPORTED,
                                    std::nullopt);
  ASSERT_NE(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::REPACKING_DISABLED,
                                    std::nullopt,
                                    std::string("Test"));
  ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::ACTIVE,
                                    common::dataStructures::Tape::REPACKING_DISABLED,
                                    std::nullopt);
  ASSERT_NE(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));

  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::DISABLED,
                                    std::nullopt,
                                    std::string("Test"));
  ASSERT_EQ(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
  catalogue.Tape()->modifyTapeState(s_adminOnAdminHost,
                                    tape.vid,
                                    common::dataStructures::Tape::ACTIVE,
                                    common::dataStructures::Tape::DISABLED,
                                    std::nullopt);
  ASSERT_NE(nullptr, scheduler.getNextMount(s_libraryName, driveName, lc));
}

TEST_P(SchedulerTest, DISABLED_repackRetrieveRequestsFailToFetchDiskSystem) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, expandRepackRequestShouldThrowIfUseBufferNotRecallButNoDirectoryCreated) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;

  auto& catalogue = getCatalogue();
  auto& scheduler = getScheduler();

  setupDefaultCatalogue();
  catalogue.DiskInstance()->createDiskInstance({"user", "host"}, "diskInstance", "no comment");
  catalogue.DiskInstanceSpace()->createDiskInstanceSpace({"user", "host"},
                                                         "diskInstanceSpace",
                                                         "diskInstance",
                                                         "eos:ctaeos:default",
                                                         10,
                                                         "no comment");
  catalogue.DiskSystem()->createDiskSystem({"user", "host"},
                                           "repackBuffer",
                                           "diskInstance",
                                           "diskInstanceSpace",
                                           tempDirectory.path(),
                                           10L * 1000 * 1000 * 1000,
                                           15 * 60,
                                           "no comment");

#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  cta::common::dataStructures::SecurityIdentity admin;
  admin.username = "admin_user_name";
  admin.host = "admin_host";

  //Create a logical library in the catalogue
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(admin,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Create logical library");

  {
    auto tape = getDefaultTape();
    tape.full = true;
    tape.state = common::dataStructures::Tape::REPACKING;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  //Create a storage class in the catalogue
  common::dataStructures::StorageClass storageClass;
  storageClass.name = s_storageClassName;
  storageClass.nbCopies = 2;
  storageClass.comment = "Create storage class";
  const std::string tapeDrive = "tape_drive";
  const uint64_t nbArchiveFilesPerTape = 10;
  const uint64_t archiveFileSize = 2 * 1000 * 1000 * 1000;

  //Simulate the writing of 10 files per tape in the catalogue
  std::set<catalogue::TapeItemWrittenPointer> tapeFilesWrittenCopy1;
  checksum::ChecksumBlob checksumBlob;
  checksumBlob.insert(cta::checksum::ADLER32, "1234");
  {
    uint64_t archiveFileId = 1;
    for (uint64_t j = 1; j <= nbArchiveFilesPerTape; ++j) {
      std::ostringstream diskFileId;
      diskFileId << (12345677 + archiveFileId);
      std::ostringstream diskFilePath;
      diskFilePath << "/public_dir/public_file_" << j;
      auto fileWrittenUP = std::make_unique<cta::catalogue::TapeFileWritten>();
      auto& fileWritten = *fileWrittenUP;
      fileWritten.archiveFileId = archiveFileId++;
      fileWritten.diskInstance = s_diskInstance;
      fileWritten.diskFileId = diskFileId.str();

      fileWritten.diskFileOwnerUid = PUBLIC_OWNER_UID;
      fileWritten.diskFileGid = PUBLIC_GID;
      fileWritten.size = archiveFileSize;
      fileWritten.checksumBlob = checksumBlob;
      fileWritten.storageClassName = s_storageClassName;
      fileWritten.vid = s_vid;
      fileWritten.fSeq = j;
      fileWritten.blockId = j * 100;
      fileWritten.copyNb = 1;
      fileWritten.tapeDrive = tapeDrive;
      tapeFilesWrittenCopy1.emplace(fileWrittenUP.release());
    }
    //update the DB tape
    catalogue.TapeFile()->filesWrittenToTape(tapeFilesWrittenCopy1);
    tapeFilesWrittenCopy1.clear();
  }

  scheduler.waitSchedulerDbSubthreadsComplete();

  bool noRecall = true;

  cta::SchedulerDatabase::QueueRepackRequest qrr(s_vid,
                                                 "file://DOES_NOT_EXIST",
                                                 common::dataStructures::RepackInfo::Type::MoveOnly,
                                                 common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                 noRecall,
                                                 0);
  scheduler.queueRepack(admin, qrr, lc);
  scheduler.waitSchedulerDbSubthreadsComplete();

  scheduler.promoteRepackRequestsToToExpand(lc, 2);
  scheduler.waitSchedulerDbSubthreadsComplete();
  auto repackRequestToExpand = scheduler.getNextRepackRequestToExpand();
  log::TimingList tl;
  utils::Timer t;
  ASSERT_THROW(scheduler.expandRepackRequest(*repackRequestToExpand, tl, t, lc), cta::ExpandRepackRequestException);
}

TEST_P(SchedulerTest, expandRepackRequestShouldNotThrowIfTapeDisabledButNoRecallFlagProvided) {
  using namespace cta;
  unitTests::TempDirectory tempDirectory;

  auto& catalogue = getCatalogue();
  auto& scheduler = getScheduler();

  setupDefaultCatalogue();
  catalogue.DiskInstance()->createDiskInstance({"user", "host"}, "diskInstance", "no comment");
  catalogue.DiskInstanceSpace()->createDiskInstanceSpace({"user", "host"},
                                                         "diskInstanceSpace",
                                                         "diskInstance",
                                                         "eos:ctaeos:default",
                                                         10,
                                                         "no comment");
  catalogue.DiskSystem()->createDiskSystem({"user", "host"},
                                           "repackBuffer",
                                           "diskInstance",
                                           "diskInstanceSpace",
                                           tempDirectory.path(),
                                           10L * 1000 * 1000 * 1000,
                                           15 * 60,
                                           "no comment");

#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  cta::common::dataStructures::SecurityIdentity admin;
  admin.username = "admin_user_name";
  admin.host = "admin_host";

  //Create a logical library in the catalogue
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(admin,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   "Create logical library");

  {
    auto tape = getDefaultTape();
    tape.full = true;
    tape.state = common::dataStructures::Tape::REPACKING;
    tape.stateReason = "Test";
    catalogue.Tape()->createTape(s_adminOnAdminHost, tape);
  }

  //Create a storage class in the catalogue
  common::dataStructures::StorageClass storageClass;
  storageClass.name = s_storageClassName;
  storageClass.nbCopies = 2;
  storageClass.comment = "Create storage class";
  const std::string tapeDrive = "tape_drive";
  const uint64_t nbArchiveFilesPerTape = 10;
  const uint64_t archiveFileSize = 2 * 1000 * 1000 * 1000;

  //Simulate the writing of 10 files per tape in the catalogue
  std::set<catalogue::TapeItemWrittenPointer> tapeFilesWrittenCopy1;
  checksum::ChecksumBlob checksumBlob;
  checksumBlob.insert(cta::checksum::ADLER32, "1234");
  {
    uint64_t archiveFileId = 1;
    for (uint64_t j = 1; j <= nbArchiveFilesPerTape; ++j) {
      std::ostringstream diskFileId;
      diskFileId << (12345677 + archiveFileId);
      std::ostringstream diskFilePath;
      diskFilePath << "/public_dir/public_file_" << j;
      auto fileWrittenUP = std::make_unique<cta::catalogue::TapeFileWritten>();
      auto& fileWritten = *fileWrittenUP;
      fileWritten.archiveFileId = archiveFileId++;
      fileWritten.diskInstance = s_diskInstance;
      fileWritten.diskFileId = diskFileId.str();

      fileWritten.diskFileOwnerUid = PUBLIC_OWNER_UID;
      fileWritten.diskFileGid = PUBLIC_GID;
      fileWritten.size = archiveFileSize;
      fileWritten.checksumBlob = checksumBlob;
      fileWritten.storageClassName = s_storageClassName;
      fileWritten.vid = s_vid;
      fileWritten.fSeq = j;
      fileWritten.blockId = j * 100;
      fileWritten.copyNb = 1;
      fileWritten.tapeDrive = tapeDrive;
      tapeFilesWrittenCopy1.emplace(fileWrittenUP.release());
    }
    //update the DB tape
    catalogue.TapeFile()->filesWrittenToTape(tapeFilesWrittenCopy1);
    tapeFilesWrittenCopy1.clear();
  }

  scheduler.waitSchedulerDbSubthreadsComplete();

  bool noRecall = true;
  std::string pathRepackBuffer = "file://" + tempDirectory.path();
  tempDirectory.append("/" + s_vid);
  tempDirectory.mkdir();
  cta::SchedulerDatabase::QueueRepackRequest qrr(s_vid,
                                                 pathRepackBuffer,
                                                 common::dataStructures::RepackInfo::Type::MoveOnly,
                                                 common::dataStructures::MountPolicy::s_defaultMountPolicyForRepack,
                                                 noRecall,
                                                 0);
  scheduler.queueRepack(admin, qrr, lc);
  scheduler.waitSchedulerDbSubthreadsComplete();

  scheduler.promoteRepackRequestsToToExpand(lc, 2);
  scheduler.waitSchedulerDbSubthreadsComplete();
  auto repackRequestToExpand = scheduler.getNextRepackRequestToExpand();
  log::TimingList tl;
  utils::Timer t;
  ASSERT_NO_THROW(scheduler.expandRepackRequest(*repackRequestToExpand, tl, t, lc));
}

TEST_P(SchedulerTest, archiveMaxDrivesVoInFlightChangeScheduleMount) {
  using namespace cta;

  setupDefaultCatalogue();
  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();
  cta::common::dataStructures::EntryLog creationLog;
  creationLog.host = "host2";
  creationLog.time = 0;
  creationLog.username = "admin1";
  cta::common::dataStructures::DiskFileInfo diskFileInfo;
  diskFileInfo.gid = GROUP_2;
  diskFileInfo.owner_uid = CMS_USER;
  diskFileInfo.path = "path/to/file";
  cta::common::dataStructures::ArchiveRequest request;
  request.checksumBlob.insert(cta::checksum::ADLER32, "1111");
  request.creationLog = creationLog;
  request.diskFileInfo = diskFileInfo;
  request.diskFileID = "diskFileID";
  request.fileSize = 100 * 1000 * 1000;
  cta::common::dataStructures::RequesterIdentity requester;
  requester.name = s_userName;
  requester.group = "userGroup";
  request.requester = requester;
  request.srcURL = "srcURL";
  request.storageClass = s_storageClassName;
  request.archiveReportURL = "test://archive-report-url";
  request.archiveErrorReportURL = "test://error-report-url";

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }

  auto tape = getDefaultTape();
  catalogue.Tape()->createTape(s_adminOnAdminHost, tape);

  const std::string driveName = "tape_drive";

  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);
  const uint64_t archiveFileId =
    scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
  scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  scheduler.waitSchedulerDbSubthreadsComplete();

  catalogue.VO()->modifyVirtualOrganizationWriteMaxDrives(s_adminOnAdminHost, s_vo, 0);

  {
    // Emulate a tape server
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    bool nextMount = scheduler.getNextMountDryRun(s_libraryName, driveName, lc);
    //nextMount should be false as the VO write max drives is 0
    ASSERT_FALSE(nextMount);
    catalogue.VO()->modifyVirtualOrganizationWriteMaxDrives(s_adminOnAdminHost, s_vo, 1);
    //Reset the VO write max drives to a positive number should give a new mount
    nextMount = scheduler.getNextMountDryRun(s_libraryName, driveName, lc);
    ASSERT_TRUE(nextMount);
  }
}

// The mount policy's minimum request age is one of the three criteria which can warrant an archive
// mount, the other two being the queued bytes and the queued file count. A queue which stays below
// both of those thresholds must therefore not be mounted before the minimum request age elapsed.
TEST_P(SchedulerTest, archiveMountPolicyMinRequestAgeIsRespected) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);

  auto tape = getDefaultTape();
  catalogue.Tape()->createTape(s_adminOnAdminHost, tape);

  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
  }

  {
    // Queue a single small archive request: one file is below s_minFilesToWarrantAMount and its
    // size is below s_minBytesToWarrantAMount, so only the request age can warrant a mount.
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = 1000;
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:";
    request.archiveErrorReportURL = "null:";
    const uint64_t archiveFileId =
      scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  // The job has just been queued, so it is younger than the minimum request age: no mount.
  catalogue.MountPolicy()->modifyMountPolicyArchiveMinRequestAge(s_adminOnAdminHost, s_mountPolicyName, 3600);
  ASSERT_FALSE(scheduler.getNextMountDryRun(s_libraryName, driveName, lc));

  // Same queue, same drive: only lowering the minimum request age makes the mount happen, which
  // also proves the absence of a mount above was really down to the age criterion. The comparison
  // against the minimum request age is strict, hence the one second wait.
  catalogue.MountPolicy()->modifyMountPolicyArchiveMinRequestAge(s_adminOnAdminHost, s_mountPolicyName, 0);
  std::this_thread::sleep_for(std::chrono::seconds(1));
  ASSERT_TRUE(scheduler.getNextMountDryRun(s_libraryName, driveName, lc));
}

// Retrieve counterpart of archiveMountPolicyMinRequestAgeIsRespected above: a retrieve queue below
// both the queued bytes and the queued file count thresholds must not be mounted before the mount
// policy's minimum request age elapsed.
TEST_P(SchedulerTest, retrieveMountPolicyMinRequestAgeIsRespected) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);

  auto tape = getDefaultTape();
  catalogue.Tape()->createTape(s_adminOnAdminHost, tape);

  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
  {
    // This first initialization is normally done by the dataSession function.
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
  }

  // The file to retrieve has to be on tape first. It is kept small on purpose, so that the
  // retrieve queue it ends up in stays below s_minBytesToWarrantAMount.
  constexpr uint64_t fileSize = 1000;
  uint64_t archiveFileId;
  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::ArchiveRequest request;
    request.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.diskFileID = "diskFileID";
    request.fileSize = fileSize;
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    request.srcURL = "srcURL";
    request.storageClass = s_storageClassName;
    request.archiveReportURL = "null:";
    request.archiveErrorReportURL = "null:";
    archiveFileId = scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
    scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  }
  scheduler.waitSchedulerDbSubthreadsComplete();

  {
    // Emulate a tape server writing the file to tape. This single small file only warrants an
    // archive mount once it is older than the archive minimum request age, hence the wait.
    catalogue.MountPolicy()->modifyMountPolicyArchiveMinRequestAge(s_adminOnAdminHost, s_mountPolicyName, 0);
    std::this_thread::sleep_for(std::chrono::seconds(1));

    auto mount = scheduler.getNextMount(s_libraryName, driveName, lc);
    ASSERT_NE(nullptr, mount.get());
    ASSERT_EQ(cta::common::dataStructures::MountType::ArchiveForUser, mount->getMountType());
    mount->reportTapeSessionState(cta::common::dataStructures::TapeSessionState::Preparing);

    std::unique_ptr<cta::ArchiveMount> archiveMount(dynamic_cast<cta::ArchiveMount*>(mount.release()));
    ASSERT_NE(nullptr, archiveMount.get());
    auto archiveJobBatch = archiveMount->getNextJobBatch(1, fileSize, lc);
    ASSERT_EQ(1, archiveJobBatch.size());
    std::unique_ptr<ArchiveJob> archiveJob = std::move(archiveJobBatch.front());
    archiveJob->tapeFile.blockId = 1;
    archiveJob->tapeFile.fSeq = 1;
    archiveJob->tapeFile.checksumBlob.insert(cta::checksum::ADLER32, 0x1234abcd);
    archiveJob->tapeFile.fileSize = archiveJob->archiveFile.fileSize;
    archiveJob->tapeFile.copyNb = 1;
    archiveJob->validate();
    std::queue<std::unique_ptr<cta::ArchiveJob>> sDBarchiveJobBatch;
    std::queue<cta::catalogue::TapeItemWritten> sTapeItems;
    std::queue<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>> failedToReportArchiveJobs;
    sDBarchiveJobBatch.emplace(std::move(archiveJob));
    archiveMount->reportJobsBatchTransferred(sDBarchiveJobBatch, sTapeItems, failedToReportArchiveJobs, lc);
    archiveMount->complete();
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
  }

  {
    // Emulate the reporter process, so that the archive queue is left empty and the retrieve queue
    // below is the only queue which could warrant a mount.
    auto jobsToReport = scheduler.getNextArchiveJobsToReportBatch(10, lc);
    ASSERT_NE(0, jobsToReport.size());
    disk::DiskReporterFactory factory;
    log::TimingList timings;
    utils::Timer t;
    scheduler.reportArchiveJobsBatch(jobsToReport, factory, timings, t, lc);
    ASSERT_EQ(0, scheduler.getNextArchiveJobsToReportBatch(10, lc).size());
  }

  {
    cta::common::dataStructures::EntryLog creationLog;
    creationLog.host = "host2";
    creationLog.time = 0;
    creationLog.username = "admin1";
    cta::common::dataStructures::DiskFileInfo diskFileInfo;
    diskFileInfo.gid = GROUP_2;
    diskFileInfo.owner_uid = CMS_USER;
    diskFileInfo.path = "path/to/file";
    cta::common::dataStructures::RetrieveRequest request;
    request.archiveFileID = archiveFileId;
    request.creationLog = creationLog;
    request.diskFileInfo = diskFileInfo;
    request.dstURL = "dstURL";
    request.requester.name = s_userName;
    request.requester.group = "userGroup";
    scheduler.queueRetrieve(s_diskInstance, request, lc);
    scheduler.waitSchedulerDbSubthreadsComplete();
  }

  // The retrieve job has just been queued, so it is younger than the minimum request age: no mount.
  catalogue.MountPolicy()->modifyMountPolicyRetrieveMinRequestAge(s_adminOnAdminHost, s_mountPolicyName, 3600);
  ASSERT_FALSE(scheduler.getNextMountDryRun(s_libraryName, driveName, lc));

  // Same queue, same drive: only lowering the minimum request age makes the mount happen. The
  // comparison against the minimum request age is strict, hence the one second wait.
  catalogue.MountPolicy()->modifyMountPolicyRetrieveMinRequestAge(s_adminOnAdminHost, s_mountPolicyName, 0);
  std::this_thread::sleep_for(std::chrono::seconds(1));
  ASSERT_TRUE(scheduler.getNextMountDryRun(s_libraryName, driveName, lc));
}

#ifdef CTA_PGSCHED
// The repack archive queue is where the premature mounts reported in cta/CTA#1793 happened: a
// repack retrieve job which had been waiting for hours became an archive job carrying that same
// START_TIME, so the age check of REPACK_ARCHIVE_QUEUE_SUMMARY was satisfied the moment the job
// was queued. This drives the mount decision off a repack archive job whose START_TIME is set
// explicitly, both for a freshly queued job and for a job with the inherited (stale) one.
TEST_P(SchedulerTest, archiveForRepackMountPolicyMinRequestAgeIsRespected) {
  using namespace cta;

  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();

  setupDefaultCatalogue();
#ifdef STDOUT_LOGGING
  log::StdoutLogger dl("dummy", "unitTest");
#else
  log::DummyLogger dl("", "");
#endif
  log::LogContext lc(dl);

  // Repack mounts are filtered out altogether unless a default repack VO exists.
  {
    cta::common::dataStructures::VirtualOrganization repackVo;
    repackVo.name = "repack_vo";
    repackVo.comment = "comment";
    repackVo.writeMaxDrives = 1;
    repackVo.readMaxDrives = 1;
    repackVo.maxFileSize = 0;
    repackVo.diskInstanceName = s_diskInstance;
    repackVo.isRepackVo = true;
    catalogue.VO()->createVirtualOrganization(s_adminOnAdminHost, repackVo);
  }

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibraryName,
                                                   libraryComment);

  auto tape = getDefaultTape();
  catalogue.Tape()->createTape(s_adminOnAdminHost, tape);

  const std::string driveName = "tape_drive";
  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  {
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
  }

  auto* dbWrapper = dynamic_cast<cta::RelationalDBTestWrapper*>(&getSchedulerDB());
  ASSERT_NE(nullptr, dbWrapper);

  // Same clock the mount decision computes the job age with (see Scheduler::sortAndGetTapesForMountInfo)
  const uint64_t now = static_cast<uint64_t>(std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()));

  // Queue one repack archive job directly: getting one into that queue through the scheduler needs
  // a full repack retrieve tape session. A single small file stays well below both
  // s_minFilesToWarrantAMount and s_minBytesToWarrantAMount (both doubled for ArchiveForRepack),
  // so the request age is the only criterion which can warrant a mount. REPACK_REQUEST_ID is
  // nullable and only used for progress reporting, so no repack request is needed here.
  {
    auto conn = dbWrapper->getRelationalDB().getConn();
    auto stmt = conn.createStmt(R"SQL(
      INSERT INTO REPACK_ARCHIVE_PENDING_QUEUE (
        ARCHIVE_REQUEST_ID,
        REQUEST_JOB_COUNT,
        STATUS,
        TAPE_POOL,
        MOUNT_POLICY,
        PRIORITY,
        MIN_ARCHIVE_REQUEST_AGE,
        ARCHIVE_FILE_ID,
        SIZE_IN_BYTES,
        COPY_NB,
        START_TIME,
        CREATION_TIME,
        STORAGE_CLASS
      ) VALUES (
        1,
        1,
        :STATUS,
        :TAPE_POOL,
        :MOUNT_POLICY,
        1,
        :MIN_ARCHIVE_REQUEST_AGE,
        555,
        1000,
        1,
        :START_TIME,
        :CREATION_TIME,
        :STORAGE_CLASS
      )
    )SQL");
    stmt.bindString(":STATUS", cta::to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack));
    stmt.bindString(":TAPE_POOL", s_tapePoolName);
    stmt.bindString(":MOUNT_POLICY", s_mountPolicyName);
    stmt.bindUint64(":MIN_ARCHIVE_REQUEST_AGE", s_minArchiveRequestAge);
    stmt.bindUint64(":START_TIME", now - 10);
    stmt.bindUint64(":CREATION_TIME", now - 100000);
    stmt.bindString(":STORAGE_CLASS", s_storageClassName);
    stmt.executeNonQuery();
  }

  // The job entered the archive queue 10 seconds ago, which is less than the minimum request age:
  // no mount, even though the file it came from was created long before that.
  catalogue.MountPolicy()->modifyMountPolicyArchiveMinRequestAge(s_adminOnAdminHost, s_mountPolicyName, 3600);
  ASSERT_FALSE(scheduler.getNextMountDryRun(s_libraryName, driveName, lc));

  // Same queue, same drive: lowering the minimum request age below the job's age is enough to get
  // the mount, which also proves the absence of a mount above was down to the age criterion.
  catalogue.MountPolicy()->modifyMountPolicyArchiveMinRequestAge(s_adminOnAdminHost, s_mountPolicyName, 0);
  ASSERT_TRUE(scheduler.getNextMountDryRun(s_libraryName, driveName, lc));

  // And this is the behaviour the transformation must not produce: a START_TIME inherited from a
  // repack retrieve job which had been running for more than a day passes a 1 hour minimum
  // request age straight away.
  catalogue.MountPolicy()->modifyMountPolicyArchiveMinRequestAge(s_adminOnAdminHost, s_mountPolicyName, 3600);
  {
    auto conn = dbWrapper->getRelationalDB().getConn();
    auto stmt = conn.createStmt("UPDATE REPACK_ARCHIVE_PENDING_QUEUE SET START_TIME = :START_TIME");
    stmt.bindUint64(":START_TIME", now - 100000);
    stmt.executeNonQuery();
  }
  ASSERT_TRUE(scheduler.getNextMountDryRun(s_libraryName, driveName, lc));
}
#endif

TEST_P(SchedulerTest, getNextMountPhysicalLibraryDisabled) {
  using namespace cta;
  setupDefaultCatalogue();
  Scheduler& scheduler = getScheduler();
  auto& catalogue = getCatalogue();
  cta::common::dataStructures::EntryLog creationLog;
  creationLog.host = "host2";
  creationLog.time = 0;
  creationLog.username = "admin1";
  cta::common::dataStructures::DiskFileInfo diskFileInfo;
  diskFileInfo.gid = GROUP_2;
  diskFileInfo.owner_uid = CMS_USER;
  diskFileInfo.path = "path/to/file";
  cta::common::dataStructures::ArchiveRequest request;
  request.checksumBlob.insert(cta::checksum::ADLER32, "1111");
  request.creationLog = creationLog;
  request.diskFileInfo = diskFileInfo;
  request.diskFileID = "diskFileID";
  request.fileSize = 100 * 1000 * 1000;
  cta::common::dataStructures::RequesterIdentity requester;
  requester.name = s_userName;
  requester.group = "userGroup";
  request.requester = requester;
  request.srcURL = "srcURL";
  request.storageClass = s_storageClassName;
  request.archiveReportURL = "test://archive-report-url";
  request.archiveErrorReportURL = "test://error-report-url";

  // Create the environment for the migration to happen (library + tape)
  const std::string libraryComment = "Library comment";
  const bool libraryIsDisabled = false;
  std::optional<std::string> physicalLibraryName;
  // create the physical library first
  const auto physicalLibrary = CatalogueTestUtils::getPhysicalLibrary2();
  catalogue.PhysicalLibrary()->createPhysicalLibrary(s_adminOnAdminHost, physicalLibrary);
  const auto physLibs = catalogue.PhysicalLibrary()->getPhysicalLibraries();
  ASSERT_EQ(1, physLibs.size());

  catalogue.LogicalLibrary()->createLogicalLibrary(s_adminOnAdminHost,
                                                   s_libraryName,
                                                   libraryIsDisabled,
                                                   physicalLibrary.name,
                                                   libraryComment);
  {
    auto libraries = catalogue.LogicalLibrary()->getLogicalLibraries();
    ASSERT_EQ(1, libraries.size());
    ASSERT_EQ(s_libraryName, libraries.front().name);
    ASSERT_EQ(libraryComment, libraries.front().comment);
  }

  auto tape = getDefaultTape();
  catalogue.Tape()->createTape(s_adminOnAdminHost, tape);

  const std::string driveName = "tape_drive";

  catalogue.Tape()->tapeLabelled(s_vid, driveName);

  log::DummyLogger dl("", "");
  log::LogContext lc(dl);
  const uint64_t archiveFileId =
    scheduler.checkAndGetNextArchiveFileId(s_diskInstance, request.storageClass, request.requester, lc);
  scheduler.queueArchiveWithGivenId(archiveFileId, s_diskInstance, request, lc);
  scheduler.waitSchedulerDbSubthreadsComplete();

  catalogue.VO()->modifyVirtualOrganizationWriteMaxDrives(s_adminOnAdminHost, s_vo, 0);

  {
    // Emulate a tape server
    std::unique_ptr<cta::TapeMount> mount;
    // This first initialization is normally done by the dataSession function.
    cta::common::dataStructures::DriveInfo driveInfo = {driveName, "myHost", s_libraryName, "dummydev", "dummyslot"};
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Down},
      lc);
    cta::TapeDrivesCatalogueState(catalogue).reportDriveState(
      driveInfo,
      {.state = cta::common::dataStructures::ReportedDriveState::Up},
      lc);
    bool nextMount = scheduler.getNextMountDryRun(s_libraryName, driveName, lc);
    //nextMount should be false as the VO write max drives is 0
    ASSERT_FALSE(nextMount);
    catalogue.VO()->modifyVirtualOrganizationWriteMaxDrives(s_adminOnAdminHost, s_vo, 1);
    //Reset the VO write max drives to a positive number should give a new mount
    nextMount = scheduler.getNextMountDryRun(s_libraryName, driveName, lc);
    ASSERT_TRUE(nextMount);
    // setting the logicalLibrary to disabled should not give a new mount
    catalogue.LogicalLibrary()->setLogicalLibraryDisabled(s_adminOnAdminHost, s_libraryName, true);
    nextMount = scheduler.getNextMountDryRun(s_libraryName, driveName, lc);
    ASSERT_FALSE(nextMount);
    // now set physicalLibrary to disabled, and enable logical library, should still not be getting a mount
    cta::common::dataStructures::UpdatePhysicalLibrary pl;
    pl.name = physicalLibrary.name;
    pl.guiUrl = physicalLibrary.guiUrl.value();
    pl.webcamUrl = physicalLibrary.webcamUrl.value();
    pl.location = physicalLibrary.location.value();
    pl.nbPhysicalCartridgeSlots = physicalLibrary.nbPhysicalCartridgeSlots;
    pl.nbAvailableCartridgeSlots = physicalLibrary.nbAvailableCartridgeSlots.value();
    pl.nbPhysicalDriveSlots = physicalLibrary.nbPhysicalDriveSlots;
    pl.comment = physicalLibrary.comment.value();
    pl.isDisabled = true;
    pl.disabledReason = "testing";

    catalogue.PhysicalLibrary()->modifyPhysicalLibrary(s_adminOnAdminHost, pl);
    catalogue.LogicalLibrary()->setLogicalLibraryDisabled(s_adminOnAdminHost, s_libraryName, false);

    nextMount = scheduler.getNextMountDryRun(s_libraryName, driveName, lc);
    ASSERT_FALSE(nextMount);

    // now enable both physical and logical library, should be getting a next mount
    pl.isDisabled = false;
    catalogue.PhysicalLibrary()->modifyPhysicalLibrary(s_adminOnAdminHost, pl);
    nextMount = scheduler.getNextMountDryRun(s_libraryName, driveName, lc);
    ASSERT_TRUE(nextMount);
  }
}

TEST_P(SchedulerTest, DISABLED_retrieveMaxDrivesVoInFlightChangeScheduleMount) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, DISABLED_retrieveArchiveAllTypesMaxDrivesVoInFlightChangeScheduleMount) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTest, DISABLED_getQueuesAndMountSummariesTest) {
  ASSERT_EQ(0, 1);
}

//This test tests what is described in the use case ticket
// high priority Archive job not scheduled when Repack is running : https://gitlab.cern.ch/cta/operations/-/issues/150
TEST_P(SchedulerTest,
       DISABLED_getNextMountWithArchiveForUserAndArchiveForRepackShouldReturnBothMountsArchiveMinRequestAge) {
  ASSERT_EQ(0, 1);
}

TEST_P(SchedulerTestTriggerTapeStateChangeBehaviour, DISABLED_triggerTapeStateChangeValidScenarios) {
  ASSERT_EQ(0, 1);
}

GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST(SchedulerTestTriggerTapeStateChangeBehaviour);

#ifdef CTA_PGSCHED
static cta::RelationalDBTestFactory RelationalDBTestFactoryStatic;

INSTANTIATE_TEST_CASE_P(PostgresSchedulerDBPlusMockRelationalDBSchedulerTest,
                        SchedulerTest,
                        ::testing::Values(SchedulerTestParam(RelationalDBTestFactoryStatic)));
#else
#error Generic SchedulerTest not configured for current scheduler type
#endif
}  // namespace unitTests
