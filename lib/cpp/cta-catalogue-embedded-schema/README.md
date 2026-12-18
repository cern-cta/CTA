# Embedded catalogue schema

`cta-catalogue-embedded-schema` provides catalogue creation SQL for the schema versions included in the build, for Oracle, PostgreSQL, and SQLite.
`cta-catalogue-schema-create` and the in-memory catalogue use it to initialise databases.
`cta-catalogue-schema-verify` passes the expected SQL to the [schema checker](../../../catalogue/SchemaChecker.hpp).

CMake runs `CreateAllSchemasSQL.sh` from the [schema submodule](../../schemas/cta-catalogue-schema/) to assemble the current version’s SQL.
For other versions it uses complete files in the submodule, such as `14.0/postgres_catalogue_schema.sql`.
The [Python generator](../../../ci/build/generate_catalogue_schemas.py) embeds these files in a single C++ source file.
