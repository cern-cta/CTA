# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

include_directories (${CMAKE_CURRENT_SOURCE_DIR}
  ${PROJECT_SOURCE_DIR} ${CMAKE_BINARY_DIR} ${XROOTD_INCLUDE_DIR})

add_subdirectory(rdbms/schema)

set (CTA_SCHEDULER_SRC_FILES
  ArchiveJob.cpp
  ArchiveMount.cpp
  DiskReport.cpp
  LabelMount.cpp
  PositioningMethod.cpp
  RepackRequest.cpp
  RetrieveJob.cpp
  RetrieveMount.cpp
  Scheduler.cpp
  SchedulerDatabase.cpp
  SchedulerDatabaseFactory.cpp)

# Definitions specific to only Objectstore module lib compilation:

set (CTA_SCHEDULER_OS_SRC_FILES ${CTA_SCHEDULER_SRC_FILES}
  OStoreDB/MemQueues.cpp
  OStoreDB/OStoreDB.cpp
  OStoreDB/OStoreDBWithAgent.cpp
  OStoreDB/QueueItor.cpp)

# End of definitions specific to Objectstore lib compilation

# Definitions specific to only PostgreSched DB module lib compilation:

include_directories (${CMAKE_BINARY_DIR}/scheduler)

set (CTA_SCHEDULER_PG_SRC_FILES ${CTA_SCHEDULER_SRC_FILES}
  batching/FrontendBatchingLayer.cpp
  batching/OpportunisticArchiveBatchQueueing.cpp
  batching/OpportunisticRetrieveBatchQueueing.cpp
  rdbms/RelationalDB.cpp
  rdbms/DeadMountArchiveRecovery.cpp
  rdbms/ArchiveMount.cpp
  rdbms/ArchiveRdbJob.cpp
  rdbms/ArchiveJobQueueItor.cpp
  rdbms/ArchiveRequest.cpp
  rdbms/Helpers.cpp
  rdbms/RetrieveMount.cpp
  rdbms/RetrieveRequest.cpp
  rdbms/RetrieveRdbJob.cpp
  rdbms/RetrieveJobQueueItor.cpp
  rdbms/RepackRequestPromotionStatistics.cpp
  rdbms/RepackRequest.cpp
  rdbms/RepackReportBatch.cpp
  rdbms/TapeMountDecisionInfo.cpp
  rdbms/TemporaryPostgresInstance.cpp
  rdbms/postgres/CommonQueueUtils.cpp
  rdbms/postgres/QueueNames.cpp
  rdbms/postgres/ArchiveJobQueue.cpp
  rdbms/postgres/RetrieveJobQueue.cpp
  rdbms/postgres/RepackRequestTracker.cpp
  rdbms/postgres/Transaction.cpp)

# End of definitions specific to Postgres scheduler lib compilation

if(NOT CTA_USE_PGSCHED)
    add_library (ctascheduler SHARED ${CTA_SCHEDULER_OS_SRC_FILES})
    target_link_libraries (ctascheduler ctacommon ctaprotobufconversions ctaobjectstore ctadisk ctatelemetryscheduler)
else()
    add_library (ctascheduler SHARED ${CTA_SCHEDULER_PG_SRC_FILES})
    target_link_libraries (ctascheduler ctaschedulerschema ctardbmspostgres ctacommon ctaprotobufconversions ctadisk cryptopp
      ctatelemetryscheduler)
endif()

set_property(TARGET ctascheduler PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctascheduler PROPERTY   VERSION "${CTA_LIBVERSION}")

install (TARGETS ctascheduler DESTINATION ${CMAKE_INSTALL_LIBDIR})

if(NOT CTA_USE_PGSCHED)
  install (FILES cta-scheduler.example.conf
    DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-lib-scheduler/examples
    PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
else()
  install (FILES cta-scheduler.pg.example.conf
    DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-lib-scheduler/examples
    RENAME cta-scheduler.example.conf
    PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
endif()

if(NOT CTA_USE_PGSCHED)
  add_library (ctaschedulerunittests SHARED
    DiskReportTest.cpp
    SchedulerDatabaseFactory.cpp
    SchedulerDatabaseTest.cpp
    SchedulerTest.cpp
    OStoreDB/OStoreDBTest.cpp
    OStoreDB/OStoreDBInitTest.cpp)
else()
  add_library (ctaschedulerunittests SHARED
    DiskReportTest.cpp
    SchedulerDatabaseFactory.cpp
    SchedulerDatabaseTest.cpp
    RelationalDBSchedulerTest.cpp
    batching/OpportunisticQueueBatcherTest.cpp
    rdbms/RelationalDBTestFixture.cpp
    rdbms/RelationalDBTest.cpp
    rdbms/RelationalDBDeadMountGcTest.cpp
    rdbms/RelationalDBFailureBatchTest.cpp
    rdbms/postgres/QueueNamesTest.cpp
    rdbms/RelationalDBMultiCopySettlementTest.cpp
    rdbms/RelationalDBRepackReportTest.cpp
    rdbms/RelationalDBRepackLockOrderTest.cpp
    rdbms/TemporaryPostgresInstanceTest.cpp)
endif()

target_link_libraries(ctaschedulerunittests PRIVATE ctascheduler ctacatalogueinmemory cta-catalogue-test-support)

set_property(TARGET ctaschedulerunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctaschedulerunittests PROPERTY   VERSION "${CTA_LIBVERSION}")

if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctaschedulerunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
