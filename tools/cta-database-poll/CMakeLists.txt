# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_manpage(cta-database-poll)

add_executable(cta-database-poll
  src/PollDatabaseCmd.cpp
  src/PollDatabaseCmdLineArgs.cpp
  src/PollDatabaseCmdMain.cpp)

target_link_libraries(cta-database-poll ctacatalogue)

install(TARGETS cta-database-poll DESTINATION ${CMAKE_INSTALL_BINDIR})
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-database-poll.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)

target_sources(ctacataloguecmdlineunittests PRIVATE
  src/PollDatabaseCmdLineArgs.cpp
  test/PollDatabaseCmdLineArgsTest.cpp)
