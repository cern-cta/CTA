# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Services copy only the installed entry point to /run/cta.
set(bundler "${CMAKE_CURRENT_SOURCE_DIR}/scripts/bundle_logging_schema.py")
set(bundle "${CMAKE_CURRENT_BINARY_DIR}/cta-logging.schema.json")
file(GLOB schemas CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/*.schema.json")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${bundler}" ${schemas})
execute_process(
  COMMAND "${Python3_EXECUTABLE}" "${bundler}" "${CMAKE_CURRENT_SOURCE_DIR}/cta-logging.schema.json"
  OUTPUT_FILE "${bundle}"
  COMMAND_ERROR_IS_FATAL ANY)
install(FILES "${bundle}" DESTINATION ${CMAKE_INSTALL_DATADIR}/cta)
