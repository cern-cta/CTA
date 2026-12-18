# Embedded catalogue schema

`cta-catalogue-embedded-schema` provides catalogue creation SQL for the schema versions included in the build, for Oracle, PostgreSQL, and SQLite.

See [Embedded catalogue schemas](../../../docs/content/dev/internals/shared-state/catalogue/index.md#embedded-catalogue-schemas) for the generation flow, consumers, and relationship to migrations.
The build is defined in [CMakeLists.txt](CMakeLists.txt); the [Python generator](../../../ci/build/generate_catalogue_schemas.py) produces the embedded C++ source.
