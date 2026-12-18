# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(ctacataloguesqlite SHARED
  SqliteArchiveFileCatalogue.cpp
  SqliteCatalogue.cpp
  SqliteFileRecycleLogCatalogue.cpp
  SqliteLogicalLibraryCatalogue.cpp
  SqliteMediaTypeCatalogue.cpp
  SqlitePhysicalLibraryCatalogue.cpp
  SqliteStorageClassCatalogue.cpp
  SqliteTapeCatalogue.cpp
  SqliteTapeFileCatalogue.cpp
  SqliteTapePoolCatalogue.cpp
  SqliteVirtualOrganizationCatalogue.cpp
)
target_link_libraries(ctacataloguesqlite PUBLIC ctardbmssqlite ctacatalogue)
