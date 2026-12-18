# SPDX-FileCopyrightText: 2015 CERN
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(ctaschemachecker SHARED
  DatabaseMetadataGetter.cpp
  DbToSQLiteStatementTransformer.cpp
  SchemaChecker.cpp
  SchemaCheckerResult.cpp
  SchemaComparer.cpp
  SQLiteSchemaComparer.cpp
  SQLiteSchemaInserter.cpp
)
target_link_libraries(ctaschemachecker PUBLIC ctacatalogue ctardbms)
set_target_properties(ctaschemachecker PROPERTIES VERSION "${CTA_LIBVERSION}" SOVERSION "${CTA_SOVERSION}")
install(TARGETS ctaschemachecker DESTINATION ${CMAKE_INSTALL_LIBDIR})
