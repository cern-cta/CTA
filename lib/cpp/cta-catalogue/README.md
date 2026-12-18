# Catalogue

The catalogue stores tape and file metadata, archive routes, mount policies, and deployment configuration.

- [Catalogue interface](include/catalogue/Catalogue.hpp) and [entity interfaces](include/catalogue/interfaces/)
- [Relational implementation and database backends](src/rdbms/)
- [Schema checker](src/schema/)
- [Catalogue tests](test/)

`test/support/` contains catalogue helpers shared with other components’ tests; linking `cta-catalogue-test-support` exposes them under `catalogue/testing/`.

The [embedded schema library](../cta-catalogue-embedded-schema/) supplies SQL for schema creation, verification, and the in-memory catalogue.

See [Catalogue internals](../../../docs/content/dev/internals/shared-state/catalogue/index.md) for the architecture, [Schema Development](../../../docs/content/dev/internals/shared-state/catalogue/schema-development.md) for schema changes, and [Catalogue Schema Releases](../../../docs/content/dev/contributing/maintainers/catalogue-schema-releases.md) for publication.
