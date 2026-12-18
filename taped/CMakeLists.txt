# SPDX-FileCopyrightText: 2021 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Scheduler ownership is shared by the daemon and drive sessions, without depending on either.
add_library(ctatapedscheduler
  SchedulerContext.cpp
)
target_link_libraries(ctatapedscheduler PUBLIC ctacommon cta-runtime ctascheduler)

add_subdirectory(scsi)
add_subdirectory(system)
add_subdirectory(file)
add_subdirectory(rao)
add_subdirectory(drive)
add_subdirectory(session)

add_library(ctatapedutils
  TapedUtils.cpp
)
target_link_libraries(ctatapedutils PUBLIC cta-runtime)

add_library(ctataped
  DriveStartupPolicy.cpp
  TapedApp.cpp
  TapeDaemon.cpp
)

# Application wiring only; session and hardware implementations belong to their own targets.
target_link_libraries(ctataped
  ctacommon
  cta-runtime
  ctatapedscheduler
  ctatapedsession
  ctatelemetrytaped
  ctatapedutils
  ${PROTOBUF3_LIBRARIES}
)

add_library(ctatapedunittests SHARED
  DriveStartupPolicyTest.cpp
  TapeDaemonTest.cpp
)
set_property(TARGET ctatapedunittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctatapedunittests PROPERTY VERSION "${CTA_LIBVERSION}")
target_link_libraries(ctatapedunittests PRIVATE cta-catalogue-test-support ctataped cta-unit-test-helper)
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctatapedunittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()

add_executable (cta-taped cta-taped.cpp)
target_link_libraries(cta-taped ctataped cta-runtime)

if(NOT CTA_USE_PGSCHED)
  set(CTA_TAPED_EXAMPLE_CONFIG ${CMAKE_CURRENT_SOURCE_DIR}/cta-taped.example.toml)
else()
  set(CTA_TAPED_EXAMPLE_CONFIG ${CMAKE_CURRENT_SOURCE_DIR}/cta-taped.pg.example.toml)
endif()

add_custom_target(cta-taped-config-check
  COMMAND $<TARGET_FILE:cta-taped>
    --config-strict
    --config ${CTA_TAPED_EXAMPLE_CONFIG}
    --config-check
  DEPENDS cta-taped
  COMMENT "Validating the cta-taped example configuration" VERBATIM)
add_dependencies(cta-example-config-checks cta-taped-config-check)

add_manpage (cta-taped)

install (TARGETS cta-taped DESTINATION ${CMAKE_INSTALL_BINDIR})
install(FILES tape-encryption-keys.schema.json DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-taped/examples)
install (FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-taped.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)
if(NOT CTA_USE_PGSCHED)
  install (FILES cta-taped.example.toml
    DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-taped/examples
    PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
else()
  install (FILES cta-taped.pg.example.toml
    DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-taped/examples
    RENAME cta-taped.example.toml
    PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
endif()
