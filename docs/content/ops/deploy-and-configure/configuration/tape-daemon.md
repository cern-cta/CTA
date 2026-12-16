# Tape Daemon Configuration

Run one `cta-taped` process per tape drive, with a TOML configuration file for each process.
The packaged service reads `/etc/cta/cta-taped.toml`.
Use the [annotated example](#example-configuration) to configure the service and the [cta-taped manual](../../tools/service-manuals/cta-taped.md) for command-line options.
This page covers operational decisions and interactions between settings.

## Prepare the deployment

See [Tape Server Setup](../deployment/tape-servers.md) for host and hardware preparation.

- **Device identity:** use [stable drive paths](../deployment/udev-rules.md) so device renumbering does not change which drive a process controls.
- **Existing drive:** its registered host and logical library must match; conflicting registration prevents startup.
- **Missing logical library:** the daemon waits for the catalogue entry before starting drive sessions.
- **Multiple drives on one host:** use separate configuration files, runtime directories, and log files for each process. Assign distinct health-server ports if enabled. See [Service Runtime](service-runtime.md) for directory management.
- **Host resources:** size memory and disk concurrency for the total number of taped processes on the host.

## Drive startup and preparation

### Choose when drives come Up

Configure preparation and startup policies under `[drive.lifecycle]`.
The catalogue state found before registration selects which setting applies:

| Catalogue state | Setting | When `true` | When `false` |
| --- | --- | --- | --- |
| No drive entry | `drive.lifecycle.registration.desired_up` | Request desired `Up`. | Register desired `Down`; wait for an operator Up request. |
| Existing desired `Up` | `drive.lifecycle.startup.preserve_desired_up` | Preserve desired `Up`. | Set desired `Down`; require a new operator Up request. |
| Existing desired `Down`, with an operator, failure, absent, empty or unrecognized reason | None | Preserve desired `Down` and its reason, regardless of these settings. | Same. |
| Existing desired `Down`, recorded as caused only by the daemon stopping | `drive.lifecycle.startup.auto_up` | Request desired `Up`. | Remain desired `Down`. |

- `drive.lifecycle.startup.auto_up` does not override disabled recovery or activate newly registered drives.
- Daemon shutdown preserves operator and failure Down reasons; exiting normally does not make these drives eligible for automatic Up.
- Existing drives follow the startup policy even if registration recreates their catalogue entry.
- Registration reports `Down`; desired `Up` permits preparation, but does not mean the drive is ready for work.
- When recovery is disabled for an existing desired-Up drive, the down reason records that an operator Up request is required.

### Choose how to prepare the drive

Set `drive.lifecycle.eject_on_up` to control preparation on every Down-to-Up transition.

| Value | Preparation | Operator action on failure |
| --- | --- | --- |
| `false` | Check that the drive is empty, without changing drive configuration. A cartridge or failed probe puts the drive Down. | Remove any remaining cartridge or resolve the probe failure, then request Up again. |
| `true` | Remove any cartridge and reset drive configuration as necessary, even if the daemon did not mount the cartridge or know its identity. Failed cleanup puts the drive Down. | Resolve the cleanup failure, then request Up again. |

**Automatic recovery with a cartridge still loaded requires both `drive.lifecycle.startup.preserve_desired_up = true` and `drive.lifecycle.eject_on_up = true`.**

This setting controls initial preparation only.
Recovery cleanup after an unexpected tape-session failure still runs while the daemon owns the drive.
See [Cleanup guarantees](../../../concepts/components/tape-daemon.md#cleanup-guarantees) and [failure recovery](../../troubleshooting/tape-daemon.md#tape-daemon-failure-recovery).

## Retrieve disk-space backpressure

CTA queries EOS free space through XRootD for catalogue disk systems configured with `eosSpace:` or `eos:` queries.
Set the query and refresh interval with `cta-admin diskinstancespace`, and the destination matching, free-space margin and sleep time with `cta-admin disksystem`; see the [admin command reference](../../tools/cta-admin.md).
CTA skips unsupported query protocols.
If a query fails, CTA logs a warning and continues retrieval without backpressure.

## Recommended Access Order

RAO reduces positioning during retrieval.
See [RAO concepts](../../../concepts/tape/rao.md) for hardware and software ordering.

Enable RAO through `enabled_features`:

| Features | Retrieval order |
| --- | --- |
| `hardware_rao` (default) | Use the drive's ordering when supported; otherwise keep the scheduler's order. |
| `software_rao` | Use `transfers.retrieve.rao_software_algorithm`, without querying hardware RAO. |
| Both | Prefer hardware RAO; use software if hardware is unavailable or fails. |
| Neither | Keep the scheduler's order. |

The software algorithm can be `linear`, `random` or `sltf`.
For `sltf`, populate `nbwraps`, `minlpos` and `maxlpos` on the catalogue media type using `cta-admin mediatype`.
The setting is ignored unless `software_rao` is enabled.

After a retrieval, check `executedRAOAlgorithm` in the session logs to see which algorithm ran.
Hardware failures disable hardware RAO for the rest of that session and are logged with the cause.
If no enabled algorithm succeeds, retrieval continues in the scheduler's order.
RAO is not used for Enstore-labelled tapes.

## Set up encryption

To use [native drive encryption](../../../concepts/tape/drives.md#encryption), configure the tape servers to read the keys, then [assign a key name to the tape pool in the catalogue](../../run-and-maintain/administration/tapes-and-drives.md#encryption).
The pool selects the key for new tapes; each tape's recorded key name determines which key is used for later reads and appends.

On each tape server, set `transfers.encryption_enabled = true` in the daemon configuration.
Set `transfers.encryption.key_file` to the absolute path of the JSON key file, or use the default `/etc/cta/tape-encryption-keys.json`.
Both `cta-taped` and `cta-readtp` read the file when they need a key for a mount.
Restrict read access to these processes and authorised administrators.
For the packaged service, we recommend setting the file owner and group to `root:cta` and the permissions to `0640`.

The JSON file maps key names to their values.
Names must be unique and match those in the catalogue exactly.
Do not change the value stored under an existing name: tapes written with that name still need the original key.
The example below uses placeholders for two keys:

```json
{
  "atlas_v1": "replace-with-the-first-key",
  "atlas_v2": "replace-with-the-second-key"
}
```

CTA passes the decoded string bytes directly to the drive, without hexadecimal or Base64 decoding.
Keys must contain 1 to 32 bytes and cannot contain NUL.
The drive interface pads shorter keys with zeros.
The packaged schema at `/usr/share/doc/cta-taped/examples/tape-encryption-keys.schema.json` checks the file structure and string lengths in characters.
CTA checks the selected key in bytes at mount time.
If the file cannot be read or parsed, or the required key is missing or invalid, the mount fails.

When adding a key, keep the existing keys alongside it.
Write the updated file to a temporary file in the same directory, then rename it over the original so a mount cannot read a partially written file.
Key-file updates do not require a restart.

## Validate and apply changes

1. Start from the [complete example](#example-configuration) and set the drive identity, connection files, and site policies.
2. Validate with the same strictness used by the service:

   ```sh
   cta-taped --config /etc/cta/cta-taped.toml --config-strict --config-check
   ```

   See [Service Runtime](service-runtime.md#strict-config-checking) for strict-checking requirements.
   Configuration checking exits without starting the daemon; it does not verify database connectivity or hardware operation.
3. Restart the affected service to apply changes. `SIGHUP` reopens the log file; it does not reload configuration.
4. Check the drive's desired state, reported state, and down reason with `cta-admin dr ls`.
5. If the startup policy leaves the drive Down, request Up when ready:

   ```sh
   cta-admin dr up <drive-name>
   ```

6. Confirm the drive becomes available and completes an archive/retrieve check.

An orderly restart waits for the active tape session to finish.
Allow enough service-stop time for transfers and cleanup; see [Requests to stop](../../../concepts/components/tape-daemon.md#requests-to-stop).
The packaged systemd unit uses `TimeoutStopSec=12h` to allow long transfers and cleanup while bounding the wait for shutdown.
After 12 hours, systemd forcibly terminates the daemon even if it is still making progress.
Locally maintained units, including per-drive templates, need the same setting to allow this draining period.
To roll back configuration, restore the previous file, validate it, and restart the affected service.

## Example configuration

The annotated examples are the complete settings reference.
Choose the variant matching the compiled scheduler backend and replace deployment-specific values.
The installed package provides the matching variant as `/usr/share/doc/cta-taped/examples/cta-taped.example.toml`.

??? example "Objectstore scheduler"

    ```toml
    --8<--
    taped/cta-taped.example.toml
    --8<--
    ```

??? example "PostgreSQL scheduler"

    ```toml
    --8<--
    taped/cta-taped.pg.example.toml
    --8<--
    ```

## Command reference

See the [cta-taped manual](../../tools/service-manuals/cta-taped.md) for the complete command-line option reference.
