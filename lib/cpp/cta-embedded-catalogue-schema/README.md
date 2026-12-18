# Embedded catalogue schema

`cta-embedded-catalogue-schema` provides SQL for each catalogue version and database.
The create command and in-memory catalogue use it to initialise databases.
The verify command passes the expected SQL to the [schema checker](../cta-catalogue/src/schema/).

CMake runs `CreateAllSchemasSQL.sh` from the [schema submodule](../../schemas/cta-catalogue-schema/) to assemble the current version’s SQL.
For other versions it uses complete files in the submodule, such as `14.0/postgres_catalogue_schema.sql`.
The [Python generator](../../../ci/build/generate_catalogue_schemas.py) embeds these files in a single C++ source file.
