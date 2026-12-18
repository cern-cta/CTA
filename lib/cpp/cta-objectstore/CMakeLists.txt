# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Public headers include the generated objectstore/cta.pb.h.
set(proto_dir "${CMAKE_CURRENT_BINARY_DIR}/include/objectstore")
set(CTAProtoSources "${proto_dir}/cta.pb.cc")
set(CTAProtoHeaders "${proto_dir}/cta.pb.h")
add_custom_command(
  OUTPUT ${CTAProtoSources} ${CTAProtoHeaders}
  COMMAND ${CMAKE_COMMAND} -E make_directory "${proto_dir}"
  COMMAND ${PROTOBUF3_PROTOC3_EXECUTABLE}
    --cpp_out "${proto_dir}"
    -I "${CMAKE_CURRENT_SOURCE_DIR}/proto"
    "${CMAKE_CURRENT_SOURCE_DIR}/proto/cta.proto"
  DEPENDS proto/cta.proto
  COMMENT "Generating objectstore protocol buffers"
  VERBATIM)
add_custom_target(ctaobjectstore-generated-headers DEPENDS ${CTAProtoHeaders})
add_dependencies(cta-generated-headers ctaobjectstore-generated-headers)

if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CTA_SANITIZERS MATCHES "(^|,)address(,|$)")
  # GCC 14 + ASan flags protobuf's adjacent-field copies as overflows.
  # Keep the warning visible without failing generated-code builds; normal builds retain -Werror.
  set_property(SOURCE ${CTAProtoSources} APPEND PROPERTY COMPILE_OPTIONS -Wno-error=stringop-overflow)
endif()

add_library (ctaobjectstore SHARED
  ${CTAProtoSources}
  src/ObjectOps.cpp
  src/RootEntry.cpp
  src/Agent.cpp
  src/AgentHeartbeatThread.cpp
  src/AgentReference.cpp
  src/AgentWrapper.cpp
  src/AgentRegister.cpp
  src/AgentWatchdog.cpp
  src/ArchiveQueue.cpp
  src/ArchiveQueueShard.cpp
  src/ArchiveQueueToTransferAlgorithms.cpp
  src/ArchiveQueueToReportAlgorithms.cpp
  src/ArchiveQueueFailedAlgorithms.cpp
  src/ArchiveQueueToReportToRepackForSuccessAlgorithms.cpp
  src/ArchiveQueueToReportToRepackForFailureAlgorithms.cpp
  src/ArchiveQueueToTransferForRepackAlgorithms.cpp
  src/RetrieveQueue.cpp
  src/RetrieveQueueShard.cpp
  src/RetrieveQueueToTransferAlgorithms.cpp
  src/RetrieveQueueToReportAlgorithms.cpp
  src/RetrieveQueueFailedAlgorithms.cpp
  src/RetrieveQueueToReportToRepackForSuccessAlgorithms.cpp
  src/RetrieveQueueToReportToRepackForFailureAlgorithms.cpp
  src/Sorter.cpp
  src/ArchiveRequest.cpp
  src/RetrieveRequest.cpp
  src/DriveRegister.cpp
  src/RepackIndex.cpp
  src/RepackRequest.cpp
  src/RepackQueue.cpp
  src/RepackQueuePendingAlgorithms.cpp
  src/RepackQueueToExpandAlgorithms.cpp
  src/GarbageCollector.cpp
  src/QueueCleanup.cpp
  src/BackendVFS.cpp
  src/BackendRados.cpp
  src/BackendPopulator.cpp
  src/BackendFactory.cpp
  src/ProtocolBuffersAlgorithms.cpp
  src/GenericObject.cpp
  src/SchedulerGlobalLock.cpp
  src/ValueCountMap.cpp
  src/Helpers.cpp
  src/RetrieveActivityCountMap.cpp)
add_public_headers(ctaobjectstore)
target_include_directories(ctaobjectstore PUBLIC
  "${CMAKE_CURRENT_BINARY_DIR}/include"
  ${PROTOBUF3_INCLUDE_DIRS})
set_property(TARGET ctaobjectstore PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctaobjectstore PROPERTY   VERSION "${CTA_LIBVERSION}")

target_link_libraries(ctaobjectstore
  cta-catalogue-headers
  rados
  cryptopp
  ctacommon
  ctadisk
  ctaprotobufconversions
  ctatelemetryobjectstore
  ctatelemetryscheduler)
set_source_files_properties(src/BackendRados.cpp PROPERTIES COMPILE_OPTIONS -Wno-deprecated-declarations)
install(TARGETS ctaobjectstore DESTINATION ${CMAKE_INSTALL_LIBDIR})

set(ObjectStoreUnitTests
  test/ObjectStoreFixture.cpp
  test/BackendTest.cpp
  test/GarbageCollectorTest.cpp
  test/QueueCleanupTestUtils.cpp
  test/QueueCleanupTest.cpp
  test/QueueCleanupConcurrentTest.cpp
  test/RootEntryTest.cpp
  test/RetrieveQueueTest.cpp
  test/AlgorithmsTest.cpp
  test/SorterTest.cpp
)

add_library(ctaobjectstoreunittests SHARED ${ObjectStoreUnitTests})
set_property(TARGET ctaobjectstoreunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctaobjectstoreunittests PROPERTY   VERSION "${CTA_LIBVERSION}")

target_link_libraries(ctaobjectstoreunittests PRIVATE
  cta-catalogue-test-support
  rados ctacommon ctaobjectstore)
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctaobjectstoreunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
