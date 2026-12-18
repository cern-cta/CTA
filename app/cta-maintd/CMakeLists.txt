# SPDX-FileCopyrightText: 2021 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

include_directories(${CMAKE_CURRENT_SOURCE_DIR}/src)

add_subdirectory(src/routines/disk)
add_subdirectory(src/routines/repack)

add_library(ctamaintd
  src/MaintdApp.cpp
  src/RoutineRunner.cpp
  src/RoutineRunnerFactory.cpp
)


if(NOT CTA_USE_PGSCHED)
    add_subdirectory(src/routines/scheduler/objectstore)
    set(SCHEDROUTINES ctaosdbroutines)
else()
    add_subdirectory(src/routines/scheduler/rdbms)
    set(SCHEDROUTINES ctardbroutines)
endif()

target_link_libraries(ctamaintd
	ctacommon
	cta-runtime
	ctatelemetrymaintd
	ctacatalogue
	ctascheduler
	cta-service-resources
	${SCHEDROUTINES}
	ctadiskroutines
	ctarepackroutines
)

add_library(ctamaintdunittests SHARED
  test/MaintdConfigTest.cpp
  test/RoutineRunnerTest.cpp
)
target_link_libraries(ctamaintdunittests
  ctacommon
  cta-runtime
  ctamaintd
)
set_property(TARGET ctamaintdunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctamaintdunittests PROPERTY VERSION "${CTA_LIBVERSION}")
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctamaintdunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

add_executable (cta-maintd src/cta-maintd.cpp)
target_link_libraries(cta-maintd ctamaintd cta-runtime)

if(NOT CTA_USE_PGSCHED)
  set(CTA_MAINTD_EXAMPLE_CONFIG ${CMAKE_CURRENT_SOURCE_DIR}/cta-maintd.example.toml)
else()
  set(CTA_MAINTD_EXAMPLE_CONFIG ${CMAKE_CURRENT_SOURCE_DIR}/cta-maintd.pg.example.toml)
endif()

add_custom_target(cta-maintd-config-check
  COMMAND $<TARGET_FILE:cta-maintd>
    --config-strict
    --config ${CTA_MAINTD_EXAMPLE_CONFIG}
    --config-check
  DEPENDS cta-maintd
  COMMENT "Validating the cta-maintd example configuration" VERBATIM)
add_dependencies(cta-example-config-checks cta-maintd-config-check)

add_manpage (cta-maintd)

install (TARGETS cta-maintd DESTINATION ${CMAKE_INSTALL_BINDIR})
install (FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-maintd.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)
if(NOT CTA_USE_PGSCHED)
  install (FILES cta-maintd.example.toml
    DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-maintd/examples
    PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
else()
  install (FILES cta-maintd.pg.example.toml
    DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-maintd/examples
    RENAME cta-maintd.example.toml
    PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
endif()
