# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Tape-facing media-changer client.
add_library(cta-mediachanger-client SHARED
  src/CommonMarshal.cpp
  src/io.cpp
  src/IpAndPort.cpp
  src/LibrarySlot.cpp
  src/LibrarySlotParser.cpp
  src/simulation/VirtualMediaChanger.cpp
  src/MediaChangerFactory.cpp
  src/MediaChangerProxy.cpp
  src/MessageHeader.cpp
  src/DmcProxy.cpp
  src/RmcMarshal.cpp
  src/RmcMountMsgBody.cpp
  src/RmcProxy.cpp
  src/RmcUnmountMsgBody.cpp)

add_public_headers(cta-mediachanger-client)
set_property(TARGET cta-mediachanger-client PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET cta-mediachanger-client PROPERTY VERSION "${CTA_LIBVERSION}")

target_link_libraries(cta-mediachanger-client PUBLIC ctacommon cta-runtime)

# Unit tests
add_library(cta-mediachanger-client-unit-tests SHARED
  test/MediaChangerFactoryTest.cpp
  test/VirtualMediaChangerTest.cpp
  test/IoTest.cpp
  test/LibrarySlotParserTest.cpp
  test/LibrarySlotTest.cpp)

set_property(TARGET cta-mediachanger-client-unit-tests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET cta-mediachanger-client-unit-tests PROPERTY VERSION "${CTA_LIBVERSION}")

target_link_libraries(cta-mediachanger-client-unit-tests PRIVATE cta-mediachanger-client)

# Use marker locking on filesystems that do not support flock across nodes.
# All clients sharing a virtual library must use the same locking protocol.
# Interrupted operations can leave stale markers that require manual removal.
option(CTA_VIRTUAL_CHANGER_MARKER_LOCK "Use exclusive marker creation on storage without shared flock support" OFF)
if(CTA_VIRTUAL_CHANGER_MARKER_LOCK)
  target_compile_definitions(cta-mediachanger-client PRIVATE CTA_VIRTUAL_CHANGER_MARKER_LOCK)
  target_compile_definitions(cta-mediachanger-client-unit-tests PRIVATE CTA_VIRTUAL_CHANGER_MARKER_LOCK)
endif()

# Install
install(TARGETS cta-mediachanger-client DESTINATION ${CMAKE_INSTALL_LIBDIR})
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS cta-mediachanger-client-unit-tests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
