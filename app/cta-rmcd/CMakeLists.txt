# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Executable
add_executable(cta-rmcd
  src/cta-rmcd.cpp
  src/RmcdApp.cpp
  src/rmc_serv.cpp
  src/rmc_marshall_element.cpp
  src/rmc_procreq.cpp
  src/rmc_sendrep.cpp
  src/rmc_send_scsi_cmd.cpp
  src/rmc_smcsubr.cpp)

target_link_libraries(cta-rmcd PRIVATE cta-rmc ctacommon cta-runtime ctatelemetryrmcd)

# Config checker
set(CTA_RMCD_EXAMPLE_CONFIG ${CMAKE_CURRENT_SOURCE_DIR}/cta-rmcd.example.toml)

add_custom_target(cta-rmcd-config-check
  COMMAND $<TARGET_FILE:cta-rmcd>
    --config-strict
    --config ${CTA_RMCD_EXAMPLE_CONFIG}
    --config-check
  DEPENDS cta-rmcd
  COMMENT "Validating the cta-rmcd example configuration" VERBATIM)
add_dependencies(cta-example-config-checks cta-rmcd-config-check)

# Man pages
add_manpage(cta-rmcd)

# Install
install(TARGETS cta-rmcd DESTINATION ${CMAKE_INSTALL_BINDIR})
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-rmcd.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)
install(FILES ${CTA_RMCD_EXAMPLE_CONFIG}
  DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-rmcd/examples
  PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
