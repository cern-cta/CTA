# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(cta-runtime SHARED
  src/Application.cpp
  src/config/ConfigLoader.cpp
  src/config/EnvironmentSubstitution.cpp
  src/config/ValidationResult.cpp
  src/config/parsing/ParseResult.cpp
  src/config/parsing/TomlParser.cpp
  src/health/HealthServer.cpp
  src/signals/SignalReactor.cpp
  src/signals/SignalReactorBuilder.cpp
  src/signals/SignalUtils.cpp)

set_property(TARGET cta-runtime PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET cta-runtime PROPERTY VERSION "${CTA_LIBVERSION}")
target_link_libraries(cta-runtime PUBLIC ctacommon ctatelemetry PRIVATE nlohmann_json::nlohmann_json)
if(CTA_PACKAGE_FORMAT STREQUAL "deb")
  # Debian ships cpp-httplib as a shared library rather than a header-only library.
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(HTTPLIB REQUIRED IMPORTED_TARGET cpp-httplib)
  target_link_libraries(cta-runtime PRIVATE PkgConfig::HTTPLIB)
endif()
add_public_headers(cta-runtime)
target_include_directories(cta-runtime PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

# Unit tests
add_library(cta-runtime-unit-tests SHARED
  test/ApplicationTest.cpp
  test/SafeRunTest.cpp
  test/cli/ArgParserTest.cpp
  test/config/CommonConfigTest.cpp
  test/config/ConfigLoaderTest.cpp
  test/config/EnvironmentSubstitutionTest.cpp
  test/config/ValidationResultTest.cpp
  test/config/parsing/ReflectionTest.cpp
  test/health/HealthServerTest.cpp
  test/signals/SignalReactorTest.cpp)

set_property(TARGET cta-runtime-unit-tests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET cta-runtime-unit-tests PROPERTY VERSION "${CTA_LIBVERSION}")
target_link_libraries(cta-runtime-unit-tests PRIVATE cta-runtime nlohmann_json::nlohmann_json)

# Install
install(TARGETS cta-runtime DESTINATION ${CMAKE_INSTALL_LIBDIR})
if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS cta-runtime-unit-tests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
