# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_manpage(cta-catalogue-schema-create)

add_executable(cta-catalogue-schema-create
  src/CreateSchemaCmd.cpp
  src/CreateSchemaCmdLineArgs.cpp
  src/CreateSchemaCmdMain.cpp)

if(CTA_WITH_ORACLE)
  target_compile_definitions(cta-catalogue-schema-create PRIVATE SUPPORT_OCCI)
endif()

target_link_libraries(cta-catalogue-schema-create ctacatalogue cta-catalogue-embedded-schema)

install(TARGETS cta-catalogue-schema-create DESTINATION ${CMAKE_INSTALL_BINDIR})
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-catalogue-schema-create.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)

target_sources(ctacataloguecmdlineunittests PRIVATE
  src/CreateSchemaCmdLineArgs.cpp
  test/CreateSchemaCmdLineArgsTest.cpp)
