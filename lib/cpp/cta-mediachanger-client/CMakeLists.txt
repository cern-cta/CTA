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

# Install
install(TARGETS cta-mediachanger-client DESTINATION ${CMAKE_INSTALL_LIBDIR})
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS cta-mediachanger-client-unit-tests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
