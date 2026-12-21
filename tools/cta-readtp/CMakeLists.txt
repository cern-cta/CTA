# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

find_package(ZLIB REQUIRED)

add_executable(cta-readtp
  src/ReadtpCmd.cpp
  src/ReadtpCmdMain.cpp
  src/ReadtpCmdLineArgs.cpp
  src/TapeFseqRange.cpp
  src/TapeFseqRangeSequence.cpp
  src/TapeFseqRangeListSequence.cpp
  src/TapeFseqSequenceParser.cpp)

target_link_libraries(cta-readtp PRIVATE
  cta-runtime
  ctardbms
  ctacommon
  ctatapedutils
  ctatapeddrive
  ctatapedfile
  ctatapedsystem
  ctascheduler
  ctadisk
  cta-mediachanger-client
  ctacatalogue
  ZLIB::ZLIB)

add_manpage(cta-readtp)

install(TARGETS cta-readtp DESTINATION ${CMAKE_INSTALL_BINDIR})
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-readtp.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)
