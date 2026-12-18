# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(ctacataloguepostgres SHARED
  PostgresArchiveFileCatalogue.cpp
  PostgresCatalogue.cpp
  PostgresFileRecycleLogCatalogue.cpp
  PostgresLogicalLibraryCatalogue.cpp
  PostgresMediaTypeCatalogue.cpp
  PostgresPhysicalLibraryCatalogue.cpp
  PostgresStorageClassCatalogue.cpp
  PostgresTapeCatalogue.cpp
  PostgresTapeFileCatalogue.cpp
  PostgresTapePoolCatalogue.cpp
  PostgresVirtualOrganizationCatalogue.cpp
  PostgresqlCatalogueFactory.cpp
)
target_include_directories(ctacataloguepostgres PRIVATE ${PostgreSQL_INCLUDE_DIRS})
target_link_libraries(ctacataloguepostgres PRIVATE ctardbmspostgres ctacatalogue)
set_property(SOURCE PostgresqlCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")
