# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_compile_options(-Wshadow)

add_library(ctastatistics SHARED
  src/Statistics.cpp
  src/FileStatistics.cpp
  src/DatabaseStatisticsService.cpp
  src/DatabaseStatisticsServiceFactory.cpp
  src/StatisticsServiceFactory.cpp
  src/JsonStatisticsService.cpp)

set_property(TARGET ctastatistics PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctastatistics PROPERTY VERSION "${CTA_LIBVERSION}")

install(TARGETS ctastatistics DESTINATION ${CMAKE_INSTALL_LIBDIR})

target_link_libraries(ctastatistics
  PUBLIC ctacatalogue
  ctacommon
  ctaschemachecker
  ctardbms
  PRIVATE nlohmann_json::nlohmann_json)

add_executable(cta-statistics-save
  src/StatisticsSaveCmd.cpp
  src/StatisticsSaveCmdLineArgs.cpp
  src/StatisticsSaveCmdMain.cpp)

target_link_libraries(cta-statistics-save ctastatistics)

install(TARGETS cta-statistics-save DESTINATION ${CMAKE_INSTALL_BINDIR})

add_executable(cta-statistics-update
  src/StatisticsUpdateCmd.cpp
  src/StatisticsUpdateCmdLineArgs.cpp
  src/StatisticsUpdateCmdMain.cpp)

target_link_libraries(cta-statistics-update ctastatistics)

install(TARGETS cta-statistics-update DESTINATION ${CMAKE_INSTALL_BINDIR})

add_manpage(cta-statistics-save)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-statistics-save.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)

add_manpage(cta-statistics-update)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-statistics-update.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)

target_sources(ctacataloguecmdlineunittests PRIVATE test/StatisticsTest.cpp)
target_link_libraries(ctacataloguecmdlineunittests PRIVATE ctastatistics nlohmann_json::nlohmann_json)
