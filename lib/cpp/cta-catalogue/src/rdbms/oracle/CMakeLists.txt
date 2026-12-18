# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(ctacatalogueocci SHARED
  OracleArchiveFileCatalogue.cpp
  OracleCatalogue.cpp
  OracleCatalogueFactory.cpp
  OracleFileRecycleLogCatalogue.cpp
  OracleLogicalLibraryCatalogue.cpp
  OracleMediaTypeCatalogue.cpp
  OraclePhysicalLibraryCatalogue.cpp
  OracleStorageClassCatalogue.cpp
  OracleTapeCatalogue.cpp
  OracleTapeFileCatalogue.cpp
  OracleTapePoolCatalogue.cpp
  OracleVirtualOrganizationCatalogue.cpp
)
target_include_directories(ctacatalogueocci PRIVATE ${ORACLE-INSTANTCLIENT_INCLUDE_DIRS})
target_link_libraries(ctacatalogueocci PRIVATE ctardbmsocci ctacatalogue)
set_property(SOURCE OracleCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")
