# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_executable(cta-objectstore-dump-object src/cta-objectstore-dump-object.cpp)
target_link_libraries(cta-objectstore-dump-object PRIVATE ctaobjectstore ctacommon nlohmann_json::nlohmann_json)

install(TARGETS cta-objectstore-dump-object DESTINATION ${CMAKE_INSTALL_BINDIR})
