# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

#
# Compiled protocol buffers (for ChecksumBlob)
#

configure_file(${CMAKE_CURRENT_SOURCE_DIR}/insert_cta_scheduler_version.sql.in insert_cta_scheduler_version.sql.filled.in)

add_custom_command(OUTPUT postgres_scheduler_schema.cpp.in
  COMMAND sed 's/^/\ \ \"/' insert_cta_scheduler_version.sql.filled.in ${CMAKE_CURRENT_SOURCE_DIR}/postgres_scheduler_schema.sql | sed 's/$$/\"/' > postgres_scheduler_schema.cpp.in
  DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/postgres_scheduler_schema.sql insert_cta_scheduler_version.sql.filled.in)

add_custom_command(OUTPUT PostgresSchedulerSchema.cpp
  COMMAND sed -e '/CTA_SQL_SCHEMA/r postgres_scheduler_schema.cpp.in' ${CMAKE_CURRENT_SOURCE_DIR}/PostgresSchedulerSchema.before_SQL.cpp > PostgresSchedulerSchema.cpp
  DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/PostgresSchedulerSchema.before_SQL.cpp postgres_scheduler_schema.cpp.in)

# Create a library for the schema sources so they can be reused
add_library(ctaschedulerschema
  PostgresSchedulerSchema.cpp
  SchedulerSchema.cpp
)
target_link_libraries(ctaschedulerschema ctacatalogue)

# The pgsched schema has no migration tooling, so this hand-applied upgrade script must at least be
# shipped rather than living only in git. See the file's own header for when and how to run it.
# Only the pgsched flavour has a scheduler schema to migrate, and both packagings own installed files
# per flavour, so an objectstore build must not install it.
if(CTA_USE_PGSCHED)
  install (FILES manual_migration_add_wait_replicas_failure_to_disk_status.sql
    DESTINATION ${CMAKE_INSTALL_DATAROOTDIR}/doc/cta-lib-scheduler/migrations
    PERMISSIONS OWNER_READ OWNER_WRITE GROUP_READ WORLD_READ)
endif()
