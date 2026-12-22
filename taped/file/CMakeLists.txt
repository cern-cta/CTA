# SPDX-FileCopyrightText: 2003 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

include_directories(/usr/include/tirpc) # rpc headers are now provided by libtirpc-devel

set(CTATAPEDFILE_LIBRARY_SRCS
  cta/CtaFileReader.cpp
  cta/CtaReadSession.cpp
  FileReader.cpp
  FileReaderFactory.cpp
  FileWriter.cpp
  HeaderChecker.cpp
  LabelSession.cpp
  osm/OsmFileReader.cpp
  osm/OsmReadSession.cpp
  enstore/EnstoreFileReader.cpp
  enstore/EnstoreReadSession.cpp
  enstore/EnstoreLargeFileReader.cpp
  enstore/EnstoreLargeReadSession.cpp
  osm/OsmFileStructure.cpp
  CpioFileHeaderStructure.cpp
  gnutar/GnuTarFileHeaderStructure.cpp
  gnutar/GnuTarReadSession.cpp
  gnutar/GnuTarFileReader.cpp
  ReadSession.cpp
  ReadSessionFactory.cpp
  Structures.cpp
  WriteSession.cpp
)

add_executable(cta-test-basic-read-write
  BasicReadWriteTest.cpp)

target_link_libraries(cta-test-basic-read-write PRIVATE
  cta-catalogue-test-support
  ctatapedfile
  ctatapeddrive
  cta-mediachanger-client
  ctascsi
  ctatapedsystem
  ctacommon
  ctatapedsession
  gtest
  pthread)

add_library(ctatapedfile
  ${CTATAPEDFILE_LIBRARY_SRCS})

target_link_libraries(ctatapedfile
  tirpc
  ctacommon
  ctascheduler
)

add_library(ctatapedfileunittests SHARED
  StructuresTest.cpp
  FileTest.cpp
  osm/OSMFileTest.cpp
  enstore/EnstoreFileTest.cpp
  gnutar/GnuTarFileTest.cpp
)

target_include_directories(ctatapedfileunittests PRIVATE ${XROOTD_INCLUDE_DIR})

target_link_libraries(ctatapedfileunittests PRIVATE
  cta-catalogue-test-support
  ctatapedfile
  ctadisk
)

set_property(TARGET ctatapedfileunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctatapedfileunittests PROPERTY   VERSION "${CTA_LIBVERSION}")

if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctatapedfileunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

# The reader executables pull in mockWrapper and need Google Mock at the final link.
add_executable(cta-test-osm-reader
  osm/OsmReaderTest.cpp)

target_link_libraries(cta-test-osm-reader PRIVATE
  cta-catalogue-test-support
  ctacommon
  ctatapedsession
  ctatapedfile
  ctatapeddrive
  ctatapedsystem
  gmock
  gtest
)

add_executable(cta-test-enstore-large-reader
  enstore/EnstoreLargeReaderTest.cpp)

target_link_libraries(cta-test-enstore-large-reader
  ctacommon
  ctatapedsession
  ctatapedfile
  ctatapeddrive
  ctatapedsystem
  gmock
  gtest
)

add_executable(cta-test-gnutar-reader
  gnutar/GnuTarReaderTest.cpp)

target_link_libraries(cta-test-gnutar-reader
  ctacommon
  ctatapedsession
  ctatapedfile
  ctatapeddrive
  ctatapedsystem
  gmock
  gtest
)

# RPMs retain a separate reader package; Debian includes these in the optional tests package.
if(CTA_BUILD_TEST_PACKAGES OR CTA_PACKAGE_FORMAT STREQUAL "rpm")
  install(TARGETS cta-test-osm-reader cta-test-enstore-large-reader cta-test-gnutar-reader
          DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()
