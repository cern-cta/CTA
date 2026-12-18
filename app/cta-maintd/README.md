# Maintenance daemon

`cta-maintd` runs periodic scheduler work, including disk reporting, repack, and backend-specific cleanup.

- `src/RoutineRunner.cpp`: routine execution loop.
- `src/RoutineRunnerFactory.cpp`: backend-specific routine selection.
- `src/routines/`: individual routine implementations.
- `src/MaintdConfig.hpp`: configuration definitions and validation.
- `test/`: configuration and routine runner tests.

See [Maintenance Daemon internals](../../docs/content/dev/internals/components/maintenance-daemon.md) for execution and routine behavior, and [Operations configuration](../../docs/content/ops/deploy-and-configure/configuration/maintenance-daemon.md) for deployment settings.
