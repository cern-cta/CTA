# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Disk-file access and disk-system reporting.
add_library(ctadisk SHARED
  src/DiskReporter.cpp
  src/DiskReporterFactory.cpp
  src/EOSReporter.cpp
  src/DiskFile.cpp
  src/DiskSystem.cpp
  src/JSONDiskSystem.cpp
  src/JSONFreeSpace.cpp
  src/XrdClException.cpp
)

add_public_headers(ctadisk)

target_include_directories(ctadisk PRIVATE ${XROOTD_INCLUDE_DIR})

target_link_libraries (ctadisk XrdCl XrdUtils ctacommon)

set_property(TARGET ctadisk PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctadisk PROPERTY   VERSION "${CTA_LIBVERSION}")

add_library(ctadiskunittests SHARED
  test/DiskSystemTest.cpp
)

target_include_directories(ctadiskunittests PRIVATE ${XROOTD_INCLUDE_DIR})
target_link_libraries(ctadiskunittests PRIVATE ctadisk)

set_property(TARGET ctadiskunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctadiskunittests PROPERTY   VERSION "${CTA_LIBVERSION}")

install(TARGETS ctadisk DESTINATION ${CMAKE_INSTALL_LIBDIR})
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctadiskunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

add_manpage(cta-eosdf.sh)
install(PROGRAMS scripts/cta-eosdf.sh DESTINATION ${CMAKE_INSTALL_BINDIR})
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-eosdf.sh.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)
