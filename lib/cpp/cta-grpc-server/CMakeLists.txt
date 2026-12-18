# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# gRPC server configuration schemas; kept free of gRPC so that clients and tests can use it cheaply
add_library(cta-grpc-server-config STATIC
  src/config/AuthConfig.cpp
  src/config/ListenerConfig.cpp
  src/config/TlsConfig.cpp)

add_public_headers(cta-grpc-server-config PATTERNS grpc-server/config/*.hpp grpc-server/PbException.hpp)
target_link_libraries(cta-grpc-server-config PUBLIC cta-runtime ctacommon)

# Authentication of gRPC requests: JWT validation (JWKS cache, revoke list) and mTLS identities
find_package(OpenSSL REQUIRED)
add_library(cta-jwt-cpp INTERFACE)
target_compile_definitions(cta-jwt-cpp INTERFACE JWT_DISABLE_PICOJSON)
target_include_directories(cta-jwt-cpp INTERFACE third_party/jwt-cpp/include)
target_link_libraries(cta-jwt-cpp INTERFACE OpenSSL::Crypto nlohmann_json::nlohmann_json)

add_library(cta-grpc-server-auth STATIC
  src/auth/Authentication.cpp
  src/auth/jwt/JwkCache.cpp
  src/auth/jwt/JwksFetcher.cpp
  src/auth/jwt/JwtAuthFactory.cpp
  src/auth/jwt/JwtAuthManager.cpp)

add_public_headers(cta-grpc-server-auth PATTERNS grpc-server/auth/*.hpp)
target_link_libraries(cta-grpc-server-auth PUBLIC cta-grpc-server-config cta-runtime ctacommon gRPC::grpc++ PRIVATE curl cta-jwt-cpp)

# Plumbing shared by cta-admin-api and cta-workflow-api: TLS credentials, request logging and tracking
# and the gRPC server builder with the settings common to the CTA gRPC servers
add_library(cta-grpc-server STATIC
  src/server/RequestLogger.cpp
  src/server/RequestTracker.cpp
  src/server/ServerBuilderHelper.cpp
  src/server/TlsCredentials.cpp)

add_public_headers(cta-grpc-server PATTERNS grpc-server/server/*.hpp)
target_link_libraries(cta-grpc-server PUBLIC cta-grpc-server-config ctacommon ctatelemetryfrontend gRPC::grpc++ gRPC::grpc++_reflection)

# Unit tests for the shared gRPC server library
add_library(cta-grpc-server-unit-tests SHARED
  test/AuthConfigTest.cpp
  test/auth/jwt/JwkCacheTest.cpp
  test/auth/jwt/JwtValidationTest.cpp
  test/server/RequestLoggerTest.cpp)
target_link_libraries(cta-grpc-server-unit-tests PRIVATE cta-jwt-cpp cta-grpc-server-config cta-grpc-server-auth cta-grpc-server ctacommon cta-runtime)
set_property(TARGET cta-grpc-server-unit-tests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET cta-grpc-server-unit-tests PROPERTY VERSION "${CTA_LIBVERSION}")

if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS cta-grpc-server-unit-tests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
