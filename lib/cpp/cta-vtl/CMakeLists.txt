# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(cta-vtl SHARED
  src/InMemoryTape.cpp
  src/TapePersistence.cpp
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

# Install
install(TARGETS cta-vtl DESTINATION ${CMAKE_INSTALL_LIBDIR})
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS cta-vtl-unit-tests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
