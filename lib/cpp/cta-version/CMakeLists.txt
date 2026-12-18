# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(ctaversionheaders INTERFACE)
add_public_headers(ctaversionheaders)

configure_file(src/version.cpp.in version.cpp @ONLY)
add_library(ctaversioninfo STATIC "${CMAKE_CURRENT_BINARY_DIR}/version.cpp")
target_link_libraries(ctaversioninfo PRIVATE ctaversionheaders)
