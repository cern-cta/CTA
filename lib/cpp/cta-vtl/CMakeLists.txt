# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(cta-vtl SHARED
  src/InMemoryTape.cpp
  src/VirtualDrive.cpp
  src/VirtualMediaChanger.cpp)
add_public_headers(cta-vtl)
target_link_libraries(cta-vtl
  PUBLIC cta-runtime
  PRIVATE cryptopp)

add_library(cta-vtl-unit-tests SHARED
  test/InMemoryTapeTest.cpp
  test/VirtualDriveTest.cpp
  test/VirtualMediaChangerTest.cpp)
target_link_libraries(cta-vtl-unit-tests PRIVATE cta-vtl cta-unit-test-helper)

set_target_properties(cta-vtl cta-vtl-unit-tests PROPERTIES
  SOVERSION "${CTA_SOVERSION}"
  VERSION "${CTA_LIBVERSION}")

# Use marker locking on filesystems that do not support flock across nodes.
# All clients sharing a virtual library must use the same locking protocol.
# Interrupted operations can leave stale markers that require manual removal.
option(CTA_VIRTUAL_CHANGER_MARKER_LOCK "Use exclusive marker creation on storage without shared flock support" OFF)
if(CTA_VIRTUAL_CHANGER_MARKER_LOCK)
  target_compile_definitions(cta-vtl PRIVATE CTA_VIRTUAL_CHANGER_MARKER_LOCK)
  target_compile_definitions(cta-vtl-unit-tests PRIVATE CTA_VIRTUAL_CHANGER_MARKER_LOCK)
endif()

# Install
install(TARGETS cta-vtl DESTINATION ${CMAKE_INSTALL_LIBDIR})
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS cta-vtl-unit-tests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
