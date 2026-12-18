# SPDX-FileCopyrightText: 2015 CERN
# SPDX-FileCopyrightText: 2022 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

find_package(binutils REQUIRED)
find_package(libcap REQUIRED)
find_package(libuuid REQUIRED)
find_package(json-c REQUIRED)
find_package(ZLIB REQUIRED)

set_source_files_properties(src/checksum/CRC.cpp PROPERTIES COMPILE_OPTIONS -O2)

add_library(ctacommon SHARED
  src/CmdLineTool.cpp
  src/checksum/ChecksumBlob.cpp
  src/checksum/CRC.cpp
  src/dataStructures/CreationLog.cpp
  src/dataStructures/AdminUser.cpp
  src/dataStructures/ArchiveFile.cpp
  src/dataStructures/ArchiveFileQueueCriteriaAndFileId.cpp
  src/dataStructures/ArchiveFileSummary.cpp
  src/dataStructures/ArchiveJob.cpp
  src/dataStructures/ArchiveRequest.cpp
  src/dataStructures/ArchiveRoute.cpp
  src/dataStructures/ArchiveRouteType.cpp
  src/dataStructures/CancelRetrieveRequest.cpp
  src/dataStructures/DiskSpaceReservationRequest.cpp
  src/dataStructures/DeleteArchiveRequest.cpp
  src/dataStructures/DriveDownReason.cpp
  src/dataStructures/DesiredDriveState.cpp
  src/dataStructures/DiskFileInfo.cpp
  src/dataStructures/DiskInstance.cpp
  src/dataStructures/DiskInstanceSpace.cpp
  src/dataStructures/DriveInfo.cpp
  src/dataStructures/DriveState.cpp
  src/dataStructures/TapeSessionState.cpp
  src/dataStructures/DriveStatus.cpp
  src/dataStructures/EntryLog.cpp
  src/dataStructures/FrontendReturnCode.cpp
  src/dataStructures/JobQueueType.cpp
  src/dataStructures/LifecycleTimings.cpp
  src/dataStructures/ListStorageClassRequest.cpp
  src/dataStructures/LogicalLibrary.cpp
  src/dataStructures/MountPolicy.cpp
  src/dataStructures/MountType.cpp
  src/dataStructures/OwnerIdentity.cpp
  src/dataStructures/QueueAndMountSummary.cpp
  src/dataStructures/ReadTestResult.cpp
  src/dataStructures/RepackInfo.cpp
  src/dataStructures/RepackQueueType.cpp
  src/dataStructures/RequesterGroupMountRule.cpp
  src/dataStructures/RequesterIdentity.cpp
  src/dataStructures/RequesterMountRule.cpp
  src/dataStructures/RequesterActivityMountRule.cpp
  src/dataStructures/RetrieveJob.cpp
  src/dataStructures/RetrieveJobToAdd.cpp
  src/dataStructures/RetrieveRequest.cpp
  src/dataStructures/SecurityIdentity.cpp
  src/dataStructures/StorageClass.cpp
  src/dataStructures/Tape.cpp
  src/dataStructures/TapeDrive.cpp
  src/dataStructures/TapeFile.cpp
  src/dataStructures/TapeLog.cpp
  src/dataStructures/TestSourceType.cpp
  src/dataStructures/UpdateFileStorageClassRequest.cpp
  src/dataStructures/utils.cpp
  src/dataStructures/VirtualOrganization.cpp
  src/dataStructures/WriteTestResult.cpp
  src/exception/Backtrace.cpp
  src/exception/Errnum.cpp
  src/exception/Exception.cpp
  src/exception/NoPortInRange.cpp
  src/json/object/JSONCObject.cpp
  src/log/ExceptionLogging.cpp
  src/log/FileLogger.cpp
  src/log/LogContext.cpp
  src/log/Logger.cpp
  src/log/LogLevel.cpp
  src/log/Message.cpp
  src/log/Param.cpp
  src/log/PriorityMaps.cpp
  src/log/StdoutLogger.cpp
  src/log/StringLogger.cpp
  src/log/TimingList.cpp
  src/process/ProcessCap.cpp
  src/process/threading/CondVar.cpp
  src/process/threading/Mutex.cpp
  src/process/threading/RWLock.cpp
  src/process/threading/RWLockRdLocker.cpp
  src/process/threading/RWLockWrLocker.cpp
  src/process/threading/Semaphores.cpp
  src/process/threading/SubProcess.cpp
  src/process/threading/Thread.cpp
  src/utils/Timer.cpp
  src/utils/Base64.cpp
  src/utils/FileUtils.cpp
  src/utils/GetOptThreadSafe.cpp
  src/utils/Regex.cpp
  src/utils/strerror_r_wrapper.cpp
  src/utils/Urls.cpp
  src/utils/utils.cpp
  src/utils/StringConversions.cpp
  src/utils/ErrorUtils.cpp)

add_public_headers(ctacommon)

if(CTA_SANITIZERS MATCHES "(^|,)address(,|$)")
  target_sources(ctacommon PRIVATE src/SanitizerSuppressions.cpp)
endif()

install(TARGETS ctacommon DESTINATION ${CMAKE_INSTALL_LIBDIR})

# Keep version globals in this shared library; propagating the static archive duplicates their destructors.
target_link_libraries(ctacommon
  PRIVATE ctaversioninfo
  PUBLIC
  ctaversionheaders
  uuid
  cap
  json-c
  cryptopp
  ZLIB::ZLIB
)

add_library(ctacommonunittests SHARED
  test/checksum/ChecksumBlobTest.cpp
  test/checksum/CRCTest.cpp
  test/dataStructures/DriveDownReasonTest.cpp
  test/dataStructures/ArchiveFileTest.cpp
  test/dataStructures/LogicalLibraryTest.cpp
  test/dataStructures/StorageClassTest.cpp
  test/log/FileLoggerTest.cpp
  test/log/LogContextTest.cpp
  test/log/LogLevelTest.cpp
  test/log/ParamTest.cpp
  test/log/LoggerTest.cpp
  test/log/JsonTest.cpp
  test/log/StdoutLoggerTest.cpp
  test/log/StringLoggerTest.cpp
  test/log/LoggerParamTypeTest.cpp
  test/process/threading/CondVarTest.cpp
  test/process/threading/RWLockTest.cpp
  test/process/threading/ThreadingBlockingQTests.cpp
  test/process/threading/ThreadingMTTests.cpp
  test/process/threading/ThreadingTests.cpp
  test/utils/GetOptThreadSafeTest.cpp
  test/utils/RegexTest.cpp
  test/utils/UrlsTest.cpp
  test/utils/InterruptibleSleepTest.cpp
  test/utils/RetryWithBackoffTest.cpp
  test/utils/ScopeExitTest.cpp
  test/utils/UtilsTest.cpp
  test/json/JSONCTestObject.cpp
  test/json/JSONCObjectTest.cpp
)

target_link_libraries(ctacommonunittests PRIVATE ctacommon)

add_library(ctaexceptionunittests SHARED
  test/exception/ExceptionTest.cpp)
target_link_libraries(ctaexceptionunittests PRIVATE ctacommon)

set_target_properties(ctacommon ctacommonunittests ctaexceptionunittests PROPERTIES
  SOVERSION "${CTA_SOVERSION}"
  VERSION "${CTA_LIBVERSION}")

if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctacommonunittests ctaexceptionunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
