# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_executable(cta-smc
  src/rmc_dismount.cpp
  src/rmc_errmsg.cpp
  src/rmc_export.cpp
  src/rmc_find_cartridge.cpp
  src/rmc_get_geometry.cpp
  src/rmc_import.cpp
  src/rmc_mount.cpp
  src/rmc_read_elem_status.cpp
  src/send2rmc.cpp
  src/smc.cpp)

target_link_libraries(cta-smc cta-rmc ctacommon cta-runtime)
install(TARGETS cta-smc DESTINATION ${CMAKE_INSTALL_BINDIR})

add_manpage(cta-smc)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/cta-smc.1 DESTINATION ${CMAKE_INSTALL_MANDIR}/man1)
