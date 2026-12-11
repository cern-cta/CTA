# Scheduler Schema Upgrades

The PostgreSQL scheduler database holds transient coordination state, so the standard way to move
to a new schema version is to drop the schema and recreate it with `cta-scheduler-schema-drop` and
`cta-scheduler-schema-create`. This is the same operational practice the objectstore backend has
always used: the backend is rebuilt, not migrated. What must happen before the wipe differs per
deployment.

This page assumes the usual deployment convention of separate CTA instances for repack and for
user traffic, each with its own scheduler database. CTA does not enforce that separation; if one
instance serves both, follow the user-instance procedure.

## Repack instance

Safe at any moment; only repack state lives here, and repack requests can be resubmitted.

1. Record the running requests: `cta-admin --json repack ls > repacks-before-upgrade.json`.
2. Stop the services using this scheduler database (frontend, `cta-taped`, `cta-maintd`).
3. Drop and recreate the schema with the new software's `cta-scheduler-schema-drop` and
   `cta-scheduler-schema-create`.
4. Remove the old `<buffer URL>/<VID>` directories before resubmitting; see
   [Reusing a repack buffer](../administration/repack.md#reusing-a-repack-buffer).
5. Restart the services and resubmit each request with its original mode and mount policy
   (both shown by `repack ls`), for example
   `cta-admin repack add --vid V01001 --justmove --mountpolicy repack_mp`.

A resubmitted request restarts its accounting from scratch. Expansion skips files whose new copies
are already in the catalogue, so a repack that was partially done costs time again, never tape.

## User instance

The scheduler database of a user instance also holds queued archive and retrieve requests and
results not yet reported to the disk system. Wiping it outside a drained window strands requests
the disk system has already accepted. A **drained window** means:

1. Stop frontend queueing. The disk system keeps accepting writes, so archival latency builds up
   during the window; plan it as a scheduled intervention.
2. Let the drives finish and reporting flush: the pending and active queues reach zero. Export the
   failed queues first if operations wants to keep the failure records.
3. Stop the services, drop and recreate the schema, restart, and re-enable queueing.

## In-place migration (contingency)

A deployment that cannot take a drained window can apply additive schema changes in place with the
Liquibase changelogs; see
[PostgreSQL Schema](../../../dev/internals/shared-state/scheduler-db/postgresql/schema.md#schema-migrations).
This is the contingency, not the standard: nothing enforces the schema version yet, and the
changelogs only cover changes that can be expressed additively.
