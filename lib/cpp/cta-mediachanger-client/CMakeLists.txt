# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set (MEDIACHANGER_LIB_SRC_FILES
  src/CommonMarshal.cpp
  src/io.cpp
  src/IpAndPort.cpp
  src/LibrarySlot.cpp
  src/LibrarySlotParser.cpp
  src/MediaChangerFactory.cpp
  src/MediaChangerProxy.cpp
  src/MessageHeader.cpp
  src/DmcProxy.cpp
  src/RmcMarshal.cpp
  src/RmcMountMsgBody.cpp
  src/RmcProxy.cpp
  src/RmcUnmountMsgBody.cpp)

add_library (ctamediachanger SHARED
  ${MEDIACHANGER_LIB_SRC_FILES})
add_public_headers(ctamediachanger)
set_property(TARGET ctamediachanger PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctamediachanger PROPERTY   VERSION "${CTA_LIBVERSION}")

target_link_libraries (ctamediachanger
  ctacommon
)

install (TARGETS ctamediachanger DESTINATION ${CMAKE_INSTALL_LIBDIR})

set (MEDIACHANGER_UNIT_TESTS_LIB_SRC_FILES
  test/MediaChangerFactoryTest.cpp
  test/IoTest.cpp
  test/LibrarySlotParserTest.cpp
  test/LibrarySlotTest.cpp)

add_library (ctamediachangerunittests SHARED
  ${MEDIACHANGER_UNIT_TESTS_LIB_SRC_FILES})
set_property(TARGET ctamediachangerunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctamediachangerunittests PROPERTY   VERSION "${CTA_LIBVERSION}")

target_link_libraries (ctamediachangerunittests
  ctamediachanger)

if(CTA_BUILD_TEST_PACKAGES)
  install (TARGETS ctamediachangerunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
