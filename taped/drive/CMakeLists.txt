# SPDX-FileCopyrightText: 2003 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


add_library(ctatapeddrive
  DriveFactory.cpp
  DriveGeneric.cpp
  simulation/FakeDrive.cpp
  simulation/InMemoryTape.cpp
  simulation/VirtualDrive.cpp
  DriveCleaner.cpp
  DriveReservation.cpp
  EmptyDriveProbe.cpp
  EncryptionControl.cpp
  EncryptionKeyStore.cpp
  MountedTape.cpp
)
# Cleanup records session state without depending on the session orchestration library.
target_link_libraries(ctatapeddrive
  PRIVATE nlohmann_json::nlohmann_json
  PUBLIC ctacommon
  cryptopp
  cta-runtime
  ctascsi
  ctacatalogue
  cta-mediachanger-client
  ctatapedsystem
  ctatapedfile
  ctatapedsessionstate
  ctatelemetrytaped
)

add_executable(cta-test-tape-drive-read-write
  TapeDriveReadWriteTest.cpp)
target_link_libraries(cta-test-tape-drive-read-write
  ctatapeddrive
  cta-mediachanger-client
  ctascsi
  ctatapedsystem
  ctacommon
  ctatapedsession
  gtest
  pthread)

add_library(ctatapeddriveunittests SHARED
  DriveTest.cpp
  simulation/InMemoryTapeTest.cpp
  simulation/VirtualDriveTest.cpp
  DriveMediaTest.cpp
  DriveCleanerTest.cpp
  EmptyDriveProbeTest.cpp
  EncryptionControlTest.cpp
  MountedTapeTest.cpp
)
set_property(TARGET ctatapeddriveunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctatapeddriveunittests PROPERTY   VERSION "${CTA_LIBVERSION}")

target_link_libraries(ctatapeddriveunittests PRIVATE
  cta-catalogue-test-support
  ctacatalogueinmemory
  cta-unit-test-helper
  ctatapedsession
  ctatapedsystem
  ctatapeddrive
)
if(NOT CTA_USE_PGSCHED)
  target_link_libraries(ctatapeddriveunittests PRIVATE ctaobjectstore)
endif()

if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctatapeddriveunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
