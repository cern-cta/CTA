# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(ctacatalogueinmemory SHARED
  InMemoryCatalogue.cpp
  InMemoryCatalogueFactory.cpp
  SchemaCreatingSqliteCatalogue.cpp
)
target_link_libraries(ctacatalogueinmemory PUBLIC ctacataloguesqlite PRIVATE cta-embedded-catalogue-schema)
set_property(SOURCE InMemoryCatalogueFactory.cpp APPEND PROPERTY COMPILE_DEFINITIONS VERSION_API="${CTA_VERSION}")
